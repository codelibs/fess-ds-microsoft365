/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.ms365;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.fess.Constants;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsAction;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsKeyObject;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;

import com.microsoft.graph.models.BodyType;
import com.microsoft.graph.models.EmailAddress;
import com.microsoft.graph.models.ItemBody;
import com.microsoft.graph.models.Message;
import com.microsoft.graph.models.Recipient;
import com.microsoft.graph.models.User;

/**
 * Indexes the message bodies of the Outlook mailboxes named by the {@code mailboxes} parameter, one document per message
 * and mailbox.
 *
 * <p>A document carries the roles of the mailbox's own account, of {@code default_permissions} and of the Permissions of
 * the data config. Members and delegates of a mailbox are not read. Every failure ends the crawl with a
 * {@link DataStoreException}, so that Fess keeps the documents which were not read.</p>
 */
public class OutlookDataStore extends Microsoft365DataStore {

    private static final Logger logger = LogManager.getLogger(OutlookDataStore.class);

    /** Parameter name for the mailboxes to crawl: user principal names or object IDs. */
    protected static final String MAILBOXES = "mailboxes";

    private static final String KEEP_EXPIRES_DOCS = "keep_expires_docs";

    /** Well-known names of the folders whose messages are not indexed. */
    private static final List<String> EXCLUDED_FOLDERS = List.of("junkemail", "deleteditems");

    private static final String GRAPH_USERS_URL = "https://graph.microsoft.com/v1.0/users/";

    // scripts
    private static final String MAIL = "mail";
    private static final String MAIL_TITLE = "title";
    private static final String MAIL_CONTENT = "content";
    private static final String MAIL_FROM = "from";
    private static final String MAIL_TO = "to";
    private static final String MAIL_CC = "cc";
    private static final String MAIL_MAILBOX = "mailbox";
    private static final String MAIL_ID = "id";
    private static final String MAIL_WEB_URL = "web_url";
    private static final String MAIL_ROLES = "roles";
    private static final String MAIL_RECEIVED_DATE_TIME = "received_date_time";
    private static final String MAIL_SENT_DATE_TIME = "sent_date_time";
    private static final String MAIL_CREATED_DATE_TIME = "created_date_time";
    private static final String MAIL_LAST_MODIFIED_DATE_TIME = "last_modified_date_time";

    /**
     * Default constructor.
     */
    public OutlookDataStore() {
    }

    @Override
    protected String getName() {
        return this.getClass().getSimpleName();
    }

    @Override
    public void store(final DataConfig config, final IndexUpdateCallback callback, final DataStoreParams initParamMap) {
        // The roles are part of the document ID, so a removed reader would keep the old documents until they expire.
        if (!config.getHandlerParameterMap().containsKey(KEEP_EXPIRES_DOCS)) {
            initParamMap.put(KEEP_EXPIRES_DOCS, Constants.FALSE);
        }
        super.store(config, callback, initParamMap);
    }

    /** What the messages of one mailbox need. */
    private record Mailbox(DataConfig dataConfig, IndexUpdateCallback callback, DataStoreParams paramMap, Map<String, String> scriptMap,
            Map<String, Object> defaultDataMap, String userId, String principalName, List<String> roles, Set<String> excludedFolderIds) {
    }

    @Override
    protected void storeData(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {
        final List<String> mailboxes = getMailboxes(paramMap);
        // only the app-only permissions reach the mailboxes of other users
        for (final String name : List.of(Microsoft365Client.USERNAME_PARAM, Microsoft365Client.PASSWORD_PARAM)) {
            if (StringUtil.isNotBlank(paramMap.getAsString(name))) {
                throw new DataStoreException(name + " is not supported: " + getName() + " uses client_secret only.");
            }
        }
        final List<String> configuredRoles = mergeDefaultRoles(getDefaultPermissions(paramMap), defaultDataMap);
        checkGuestRoles(configuredRoles);

        final List<String> failedMailboxes = new ArrayList<>();
        final List<String> failedMessages = new ArrayList<>();
        try (Microsoft365Client client = createClient(paramMap)) {
            for (final String mailbox : mailboxes) {
                checkAlive();
                try {
                    final User user = client.getUser(mailbox, List.of());
                    final String userId = user.getId();
                    final String principalName = user.getUserPrincipalName();
                    if (StringUtil.isBlank(userId) || StringUtil.isBlank(principalName)) {
                        throw new DataStoreException("Microsoft Graph did not return the id and userPrincipalName of " + mailbox);
                    }
                    final SystemHelper systemHelper = ComponentUtil.getSystemHelper();
                    final List<String> roles = new ArrayList<>();
                    roles.add(systemHelper.getSearchRoleByUser(userId));
                    roles.add(systemHelper.getSearchRoleByUser(principalName));
                    roles.addAll(configuredRoles);
                    final Mailbox context = new Mailbox(dataConfig, callback, paramMap, scriptMap, defaultDataMap, userId, principalName,
                            roles.stream().distinct().collect(Collectors.toList()), getExcludedFolderIds(client, userId));

                    logger.info("Crawling the mailbox {}", principalName);
                    client.getMessages(userId, message -> {
                        checkAlive();
                        if (isTargetMessage(context, message) && !storeMessage(context, message)) {
                            failedMessages.add(message.getId());
                        }
                    });
                } catch (final Exception e) {
                    checkAlive();
                    logger.warn("Failed to crawl the mailbox {}.", mailbox, e);
                    ComponentUtil.getComponent(FailureUrlService.class)
                            .store(dataConfig, e.getClass().getCanonicalName(), GRAPH_USERS_URL + mailbox, e);
                    failedMailboxes.add(mailbox);
                }
            }
        }
        checkAlive();
        // returning normally would let Fess remove the documents which were not read
        if (!failedMailboxes.isEmpty() || !failedMessages.isEmpty()) {
            throw new DataStoreException("Failed to crawl " + failedMailboxes.size() + " mailbox(es) " + failedMailboxes + " and "
                    + failedMessages.size() + " message(s). See the failure URLs.");
        }
    }

    /**
     * Refuses guest roles among the configured ones: every message of the configured mailboxes would be found by
     * anonymous searches. The data store screen fills in Permissions with a guest role, so this is easy to do by mistake.
     *
     * @param configuredRoles the roles of {@code default_permissions} and of the Permissions of the data config
     * @throws DataStoreException if one of them is a guest role
     */
    protected void checkGuestRoles(final Collection<String> configuredRoles) {
        final List<String> guestRoles = ComponentUtil.getFessConfig().getSearchGuestRoleList();
        if (configuredRoles.stream().anyMatch(guestRoles::contains)) {
            throw new DataStoreException("The Permissions of the data config or " + DEFAULT_PERMISSIONS
                    + " include a guest role, so anonymous searches would find every message. Remove {role}guest from them.");
        }
    }

    private List<String> getMailboxes(final DataStoreParams paramMap) {
        final List<String> mailboxes = Arrays.stream(paramMap.getAsString(MAILBOXES, StringUtil.EMPTY).split(","))
                .map(String::trim)
                .filter(StringUtil::isNotBlank)
                .distinct()
                .toList();
        if (mailboxes.isEmpty()) {
            throw new DataStoreException(MAILBOXES + " is required: the user principal names or object IDs of the mailboxes.");
        }
        return mailboxes;
    }

    private Set<String> getExcludedFolderIds(final Microsoft365Client client, final String userId) {
        final Set<String> ids = new HashSet<>();
        for (final String folderName : EXCLUDED_FOLDERS) {
            final String id = client.getMailFolder(userId, folderName).getId();
            if (StringUtil.isBlank(id)) {
                throw new DataStoreException("Microsoft Graph did not return the id of the folder " + folderName);
            }
            ids.add(id);
        }
        return ids;
    }

    private boolean isTargetMessage(final Mailbox mailbox, final Message message) {
        return !Boolean.TRUE.equals(message.getIsDraft()) && !mailbox.excludedFolderIds().contains(message.getParentFolderId());
    }

    /** Returns false if the message could not be indexed. */
    private boolean storeMessage(final Mailbox mailbox, final Message message) {
        final String webLink = message.getWebLink();
        final String url =
                StringUtil.isNotBlank(webLink) ? webLink : GRAPH_USERS_URL + mailbox.principalName() + "/messages/" + message.getId();
        final CrawlerStatsHelper crawlerStatsHelper = ComponentUtil.getCrawlerStatsHelper();
        final StatsKeyObject statsKey = new StatsKeyObject(url);
        try {
            crawlerStatsHelper.begin(statsKey);
            if (StringUtil.isBlank(webLink)) {
                throw new DataStoreException("Microsoft Graph did not return the webLink of the message " + message.getId());
            }

            final Map<String, Object> resultMap = new LinkedHashMap<>(mailbox.paramMap().asMap());
            resultMap.put(MAIL, toMailMap(mailbox, message));
            crawlerStatsHelper.record(statsKey, StatsAction.PREPARED);

            final Map<String, Object> dataMap = new HashMap<>(mailbox.defaultDataMap());
            final String scriptType = getScriptType(mailbox.paramMap());
            for (final Map.Entry<String, String> entry : mailbox.scriptMap().entrySet()) {
                final Object value = convertValue(scriptType, entry.getValue(), resultMap);
                if (value != null) {
                    dataMap.put(entry.getKey(), value);
                }
            }
            crawlerStatsHelper.record(statsKey, StatsAction.EVALUATED);

            final Object roles = dataMap.get(ComponentUtil.getFessConfig().getIndexFieldRole());
            if (roles == null || roles instanceof final Collection<?> collection && collection.isEmpty()) {
                throw new DataStoreException("The message would be indexed without a role. Set role=" + MAIL + "." + MAIL_ROLES
                        + " in the script, or the Permissions of the data config.");
            }
            if (dataMap.get("url") instanceof final String statsUrl) {
                statsKey.setUrl(statsUrl);
            }

            mailbox.callback().store(newStatsParams(mailbox.paramMap(), statsKey), dataMap);
            crawlerStatsHelper.record(statsKey, StatsAction.FINISHED);
            return true;
        } catch (final CrawlingAccessException e) {
            logger.warn("Failed to index {}.", url, e);
            handleCrawlingException(mailbox.dataConfig(), crawlerStatsHelper, statsKey, url, e);
            return false;
        } catch (final Exception e) {
            logger.warn("Failed to index {}.", url, e);
            handleCrawlingThrowable(mailbox.dataConfig(), crawlerStatsHelper, statsKey, url, e);
            return false;
        } finally {
            crawlerStatsHelper.done(statsKey);
        }
    }

    private Map<String, Object> toMailMap(final Mailbox mailbox, final Message message) {
        final Map<String, Object> map = new HashMap<>();
        map.put(MAIL_TITLE, Objects.toString(message.getSubject(), StringUtil.EMPTY));
        map.put(MAIL_CONTENT, getBodyText(message));
        map.put(MAIL_FROM, toAddressText(message.getFrom()));
        map.put(MAIL_TO, toAddressText(message.getToRecipients()));
        map.put(MAIL_CC, toAddressText(message.getCcRecipients()));
        map.put(MAIL_MAILBOX, mailbox.principalName());
        map.put(MAIL_ID, message.getId());
        map.put(MAIL_WEB_URL, message.getWebLink());
        map.put(MAIL_ROLES, mailbox.roles());
        map.put(MAIL_RECEIVED_DATE_TIME, message.getReceivedDateTime());
        map.put(MAIL_SENT_DATE_TIME, message.getSentDateTime());
        map.put(MAIL_CREATED_DATE_TIME, message.getCreatedDateTime());
        map.put(MAIL_LAST_MODIFIED_DATE_TIME, message.getLastModifiedDateTime());
        return map;
    }

    /** Text is asked for, but a body which comes as HTML is stripped. */
    private String getBodyText(final Message message) {
        final ItemBody body = message.getBody();
        if (body == null || body.getContent() == null) {
            return StringUtil.EMPTY;
        }
        return body.getContentType() == BodyType.Html ? stripHtmlTags(body.getContent()) : body.getContent();
    }

    private String toAddressText(final List<Recipient> recipients) {
        if (recipients == null) {
            return StringUtil.EMPTY;
        }
        return recipients.stream().map(this::toAddressText).filter(StringUtil::isNotBlank).collect(Collectors.joining(", "));
    }

    private String toAddressText(final Recipient recipient) {
        if (recipient == null || recipient.getEmailAddress() == null) {
            return StringUtil.EMPTY;
        }
        final EmailAddress address = recipient.getEmailAddress();
        final String name = Objects.toString(address.getName(), StringUtil.EMPTY);
        final String mail = Objects.toString(address.getAddress(), StringUtil.EMPTY);
        if (name.isEmpty() || name.equals(mail)) {
            return mail;
        }
        return mail.isEmpty() ? name : name + " <" + mail + ">";
    }

    private void checkAlive() {
        if (!alive) {
            throw new DataStoreException("The Outlook crawl was stopped.");
        }
    }
}
