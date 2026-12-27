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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.fess.Constants;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client;
import org.codelibs.fess.ds.ms365.client.NotebookScope;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsAction;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsKeyObject;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;

import com.microsoft.graph.models.Notebook;
import com.microsoft.graph.models.NotebookCollectionResponse;
import com.microsoft.graph.models.Site;
import com.microsoft.kiota.ApiException;

/**
 * This class is a data store for crawling and indexing content from Microsoft OneNote.
 * It supports crawling notebooks from user accounts, groups, and SharePoint sites.
 * It extracts notebook content, metadata, and permissions for indexing.
 */
public class OneNoteDataStore extends Microsoft365DataStore {

    /**
     * Default constructor.
     */
    public OneNoteDataStore() {
    }

    private static final Logger logger = LogManager.getLogger(OneNoteDataStore.class);

    // scripts
    /** Key for the notebook object in the script map. */
    protected static final String NOTEBOOK = "notebook";
    /** Key for the notebook name in the script map. */
    protected static final String NOTEBOOK_NAME = "name";
    /** Key for the notebook contents in the script map. */
    protected static final String NOTEBOOK_CONTENTS = "contents";
    /** Key for the notebook size in the script map. */
    protected static final String NOTEBOOK_SIZE = "size";
    /** Key for the notebook creation date in the script map. */
    protected static final String NOTEBOOK_CREATED = "created";
    /** Key for the notebook last modified date in the script map. */
    protected static final String NOTEBOOK_LAST_MODIFIED = "last_modified";
    /** Key for the notebook web URL in the script map. */
    protected static final String NOTEBOOK_WEB_URL = "web_url";
    /** Key for the notebook roles in the script map. */
    protected static final String NOTEBOOK_ROLES = "roles";
    /** Parameter name for enabling the site note crawler. */
    protected static final String SITE_NOTE_CRAWLER = "site_note_crawler";
    /** Parameter name for enabling the user note crawler. */
    protected static final String USER_NOTE_CRAWLER = "user_note_crawler";
    /** Parameter name for enabling the group note crawler. */
    protected static final String GROUP_NOTE_CRAWLER = "group_note_crawler";

    @Override
    protected String getName() {
        return this.getClass().getSimpleName();
    }

    @Override
    protected void storeData(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {

        if (logger.isDebugEnabled()) {
            logger.debug("OneNote crawling started - Threads: {}, Site: {}, User: {}, Group: {}",
                    paramMap.getAsString(NUMBER_OF_THREADS, "1"), isSiteNoteCrawler(paramMap), isUserNoteCrawler(paramMap),
                    isGroupNoteCrawler(paramMap));
        }

        // Compile include_pattern/exclude_pattern once, before any notebook is listed. The three
        // scope methods below each ask for them, so a malformed one reported from there would be
        // reported three times -- and a malformed exclude_pattern that merely warned would index
        // every notebook the operator asked to keep out.
        validatePatterns(paramMap);

        // A mistyped include_pattern/exclude_pattern can silently exclude every notebook: the
        // crawl still finishes without error, it just indexes nothing. filterStats counts seen
        // vs. admitted notebooks across all three scopes so that case gets exactly one WARN
        // below, not silence and not one WARN per skipped notebook.
        final String configuredPatterns = configuredPatternNames(paramMap);
        final NotebookFilterStats filterStats = new NotebookFilterStats();

        final ReportingExecutor executorService = newFixedThreadPool(Integer.parseInt(paramMap.getAsString(NUMBER_OF_THREADS, "1")));
        try (final Microsoft365Client client = createClient(paramMap)) {
            if (isSiteNoteCrawler(paramMap)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting site notebooks crawling");
                }
                storeSiteNotes(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, client, filterStats);
                if (logger.isDebugEnabled()) {
                    logger.debug("Completed site notebooks crawling");
                }
            }
            if (isUserNoteCrawler(paramMap)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting user notebooks crawling");
                }
                storeUsersNotes(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, client, filterStats);
                if (logger.isDebugEnabled()) {
                    logger.debug("Completed user notebooks crawling");
                }
            }
            if (isGroupNoteCrawler(paramMap)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting group notebooks crawling");
                }
                storeGroupsNotes(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, client, filterStats);
                if (logger.isDebugEnabled()) {
                    logger.debug("Completed group notebooks crawling");
                }
            }
            handleListingFailures(dataConfig, client, filterStats.listingFailures());
            if (configuredPatterns != null && filterStats.matchedNothing()) {
                logger.warn(
                        "{} matched none of the {} notebook(s) seen in this crawl (site/user/group scopes combined); "
                                + "the crawl succeeded but indexed nothing. Check the pattern against the notebooks' display names.",
                        configuredPatterns, filterStats.seenCount());
            }
            if (logger.isDebugEnabled()) {
                logger.debug("OneNote crawling completed - shutting down thread executor");
            }
            shutdownExecutor(executorService, paramMap);
        } finally {
            executorService.shutdownNow();
        }

        // returning normally would let Fess remove the documents of these notebooks
        if (filterStats.downloadFailureCount() > 0) {
            throw new DataStoreException(
                    "Failed to download the content of " + filterStats.downloadFailureCount() + " notebook(s). See the failure URLs.");
        }
        checkListingFailures(filterStats.listingFailures());
    }

    /**
     * Checks if the group note crawler is enabled.
     *
     * @param paramMap The data store parameters.
     * @return true if the group note crawler is enabled, false otherwise.
     */
    protected boolean isGroupNoteCrawler(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(GROUP_NOTE_CRAWLER, Constants.TRUE));
    }

    /**
     * Checks if the user note crawler is enabled.
     *
     * @param paramMap The data store parameters.
     * @return true if the user note crawler is enabled, false otherwise.
     */
    protected boolean isUserNoteCrawler(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(USER_NOTE_CRAWLER, Constants.TRUE));
    }

    /**
     * Checks if the site note crawler is enabled.
     *
     * @param paramMap The data store parameters.
     * @return true if the site note crawler is enabled, false otherwise.
     */
    protected boolean isSiteNoteCrawler(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(SITE_NOTE_CRAWLER, Constants.TRUE));
    }

    /**
     * Stores the site notes.
     *
     * <p>With {@code site_id} set, only that site's notebooks are crawled; with it unset, every
     * site in the tenant is, the same way {@code sharePointPageDataStore} and
     * {@code sharePointDocLibDataStore} read the parameter. Before, this crawled the root site and
     * nothing else, so a notebook on any other team site was unreachable however the crawl was
     * configured -- and under delegated authentication, where the reachable sites are exactly the
     * ones the signed-in account was granted, the root site is rarely the interesting one.</p>
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     * @param filterStats The crawl's notebook include/exclude counters.
     */
    protected void storeSiteNotes(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final ExecutorService executorService,
            final Microsoft365Client client, final NotebookFilterStats filterStats) {
        final String siteId = paramMap.getAsString(SITE_ID);
        if (StringUtil.isNotBlank(siteId)) {
            final Site site;
            try {
                site = client.getSite(siteId);
            } catch (final Exception e) {
                // storeData runs storeSiteNotes, storeUsersNotes and storeGroupsNotes one after
                // another inside the same try block. Letting this propagate would abort user and
                // group notebook crawling too, not just site notebooks, so it is caught here and
                // the crawl ends in failure after the other scopes.
                logger.warn("Skipping site notebooks: unable to resolve site {}.", siteId, e);
                handleListingFailure(dataConfig, filterStats.listingFailures(), getListingUrl(null, "sites/" + siteId), e, true);
                return;
            }
            storeNotesInSite(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, client, filterStats, site);
            return;
        }

        try {
            client.getSites(site -> storeNotesInSite(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, client,
                    filterStats, site));
        } catch (final DataStoreException e) {
            // getNotebooks raises this to abort the crawl when the credentials are refused. It has
            // to reach storeData, not be folded into the "skip the site scope" case below.
            throw e;
        } catch (final Exception e) {
            logger.warn("Skipping site notebooks: unable to enumerate sites.", e);
            handleListingFailure(dataConfig, filterStats.listingFailures(), getListingUrl(null, "sites"), e, true);
        }
    }

    /**
     * Stores one site's notebooks.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     * @param filterStats The crawl's notebook include/exclude counters.
     * @param site The site whose notebooks are crawled.
     */
    protected void storeNotesInSite(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final ExecutorService executorService,
            final Microsoft365Client client, final NotebookFilterStats filterStats, final Site site) {
        // Graph has no user/group role-assignment endpoint for a site that this plugin can call
        // without Sites.FullControl.All (see Microsoft365Client's removed getSitePermissions),
        // so site notebooks carry no owner-derived roles. default_permissions is their only role
        // source.
        final List<String> roles = getDefaultPermissions(paramMap);
        final Pattern includePattern = getPattern(paramMap, INCLUDE_PATTERN);
        final Pattern excludePattern = getPattern(paramMap, EXCLUDE_PATTERN);
        final String ownerId = site.getId();
        if (StringUtil.isBlank(ownerId)) {
            // Microsoft365Client.getNotebookPage rejects a blank site id with an
            // IllegalArgumentException, which would escape the getSites consumer and take the
            // whole site scope down with it. One unusable site is not a reason to stop crawling
            // the rest of the tenant.
            logger.warn("Skipping a site with no id: {}", site.getWebUrl());
            return;
        }
        try {
            getNotebooks(client, paramMap, NotebookScope.SITE, ownerId, notebook -> {
                if (!isTargetNotebookTracked(filterStats, includePattern, excludePattern, notebook)) {
                    return;
                }
                submitNotebook(executorService, filterStats, () -> processNotebook(dataConfig, callback, paramMap, scriptMap,
                        defaultDataMap, client, NotebookScope.SITE, ownerId, notebook, roles));
            });
        } catch (final DataStoreException e) {
            throw e;
        } catch (final Exception e) {
            logger.warn("Failed to retrieve notebooks for site: {} (ID: {})", site.getDisplayName(), ownerId, e);
            handleListingFailure(dataConfig, filterStats.listingFailures(),
                    getListingUrl(site.getWebUrl(), "sites/" + ownerId + "/onenote/notebooks"), e, false);
        }
    }

    /**
     * Stores the users' notes.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     * @param filterStats The crawl's notebook include/exclude counters.
     */
    protected void storeUsersNotes(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final ExecutorService executorService,
            final Microsoft365Client client, final NotebookFilterStats filterStats) {

        if (logger.isDebugEnabled()) {
            logger.debug("Starting user notebooks processing - retrieving licensed users");
        }

        final Pattern includePattern = getPattern(paramMap, INCLUDE_PATTERN);
        final Pattern excludePattern = getPattern(paramMap, EXCLUDE_PATTERN);
        getLicensedUsers(client, user -> {
            // A user notebook already derives roles from its owner; default_permissions adds to
            // that list, it does not replace it. getUserRoles returns an immutable singleton
            // list, so the combined list is built fresh here rather than mutated in place.
            final List<String> roles = new ArrayList<>(getUserRoles(user));
            roles.addAll(getDefaultPermissions(paramMap));

            if (logger.isDebugEnabled()) {
                logger.debug("Processing notebooks for user: {} (ID: {})", user.getDisplayName(), user.getId());
            }

            try {
                getNotebooks(client, paramMap, NotebookScope.USER, user.getId(), notebook -> {
                    if (!isTargetNotebookTracked(filterStats, includePattern, excludePattern, notebook)) {
                        return;
                    }
                    if (logger.isDebugEnabled()) {
                        logger.debug("Processing notebook: {} for user: {}", notebook.getDisplayName(), user.getDisplayName());
                    }
                    submitNotebook(executorService, filterStats, () -> processNotebook(dataConfig, callback, paramMap, scriptMap,
                            defaultDataMap, client, NotebookScope.USER, user.getId(), notebook, roles));
                });
            } catch (final DataStoreException e) {
                throw e;
            } catch (final Exception e) {
                logger.warn("Failed to retrieve notebooks for user: {} (ID: {})", user.getDisplayName(), user.getId(), e);
                handleListingFailure(dataConfig, filterStats.listingFailures(),
                        getListingUrl(null, "users/" + user.getId() + "/onenote/notebooks"), e, false);
            }
        });
    }

    /**
     * Stores the groups' notes.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     * @param filterStats The crawl's notebook include/exclude counters.
     */
    protected void storeGroupsNotes(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final ExecutorService executorService,
            final Microsoft365Client client, final NotebookFilterStats filterStats) {

        if (logger.isDebugEnabled()) {
            logger.debug("Starting group notebooks processing - retrieving Microsoft 365 groups");
        }

        final Pattern includePattern = getPattern(paramMap, INCLUDE_PATTERN);
        final Pattern excludePattern = getPattern(paramMap, EXCLUDE_PATTERN);
        getMicrosoft365Groups(client, group -> {
            // A group notebook already derives roles from its owner; default_permissions adds to
            // that list, it does not replace it. getGroupRoles returns an immutable singleton
            // list, so the combined list is built fresh here rather than mutated in place.
            final List<String> roles = new ArrayList<>(getGroupRoles(group));
            roles.addAll(getDefaultPermissions(paramMap));

            if (logger.isDebugEnabled()) {
                logger.debug("Processing notebooks for group: {} (ID: {})", group.getDisplayName(), group.getId());
            }

            try {
                getNotebooks(client, paramMap, NotebookScope.GROUP, group.getId(), notebook -> {
                    if (!isTargetNotebookTracked(filterStats, includePattern, excludePattern, notebook)) {
                        return;
                    }
                    if (logger.isDebugEnabled()) {
                        logger.debug("Processing notebook: {} for group: {}", notebook.getDisplayName(), group.getDisplayName());
                    }
                    submitNotebook(executorService, filterStats, () -> processNotebook(dataConfig, callback, paramMap, scriptMap,
                            defaultDataMap, client, NotebookScope.GROUP, group.getId(), notebook, roles));
                });
            } catch (final DataStoreException e) {
                // getNotebooks throws this to abort the crawl when ignore_error is off. The net
                // below must not turn that back into a warning, or the crawl would report success
                // after indexing nothing.
                throw e;
            } catch (final Exception e) {
                logger.warn("Failed to retrieve notebooks for group: {} (ID: {})", group.getDisplayName(), group.getId(), e);
                handleListingFailure(dataConfig, filterStats.listingFailures(),
                        getListingUrl(null, "groups/" + group.getId() + "/onenote/notebooks"), e, false);
            }
        });

    }

    /**
     * Submits a notebook, counting it if its content could not be downloaded.
     */
    private void submitNotebook(final ExecutorService executorService, final NotebookFilterStats filterStats, final Runnable task) {
        executorService.execute(() -> {
            try {
                task.run();
            } catch (final ContentDownloadException e) {
                // already recorded as a failure URL
                filterStats.recordDownloadFailure();
            }
        });
    }

    /**
     * Processes a notebook.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param client The Microsoft365Client.
     * @param scope which Graph root the notebook lives under.
     * @param ownerId The user, site or group ID.
     * @param notebook The notebook.
     * @param roles The roles.
     * @throws ContentDownloadException if the content could not be downloaded, after it was recorded as a failure URL
     */
    protected void processNotebook(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Microsoft365Client client,
            final NotebookScope scope, final String ownerId, final Notebook notebook, final List<String> roles) {
        final CrawlerStatsHelper crawlerStatsHelper = ComponentUtil.getCrawlerStatsHelper();
        final Map<String, Object> dataMap = new HashMap<>(defaultDataMap);
        final Map<String, Object> resultMap = new LinkedHashMap<>(paramMap.asMap());
        final Map<String, Object> notebooksMap = new HashMap<>();
        final StatsKeyObject statsKey = new StatsKeyObject(notebook.getId());
        final DataStoreParams localParams = newStatsParams(paramMap, statsKey);

        if (logger.isDebugEnabled()) {
            logger.debug("Processing notebook: {} (ID: {}) for {} {} - Roles: {}", notebook.getDisplayName(), notebook.getId(), scope,
                    ownerId, roles.size());
        }

        // declared outside the try so the catch arms can key the failure-URL row by it: the row
        // is looked up with setUrl_Equal, so two notebooks sharing a display name would otherwise
        // collapse into one row and hide a failure.
        String url = null;
        try {
            crawlerStatsHelper.begin(statsKey);
            url = notebook.getLinks().getOneNoteWebUrl().getHref();
            logger.info("Crawling notebook URL: {} (Name: {})", url, notebook.getDisplayName());

            if (logger.isDebugEnabled()) {
                logger.debug("Retrieving notebook content for notebook: {} (ID: {})", notebook.getDisplayName(), notebook.getId());
            }

            final String contents = client.getNotebookContent(scope, ownerId, notebook.getId());
            final long size = contents != null ? contents.length() : 0L;

            if (logger.isDebugEnabled()) {
                logger.debug("Retrieved notebook content - Name: {}, Size: {} characters, Created: {}, Modified: {}",
                        notebook.getDisplayName(), size, notebook.getCreatedDateTime(), notebook.getLastModifiedDateTime());
            }

            notebooksMap.put(NOTEBOOK_NAME, notebook.getDisplayName());
            notebooksMap.put(NOTEBOOK_CONTENTS, contents);
            notebooksMap.put(NOTEBOOK_SIZE, size);
            notebooksMap.put(NOTEBOOK_CREATED, notebook.getCreatedDateTime());
            notebooksMap.put(NOTEBOOK_LAST_MODIFIED, notebook.getLastModifiedDateTime());
            notebooksMap.put(NOTEBOOK_WEB_URL, url);

            // roles may be shared across concurrent notebook-processing threads for the same
            // owner (storeUsersNotes/storeGroupsNotes build it once per user/group before
            // dispatching one executorService task per notebook), so it must not be mutated in
            // place here. The data config's own Permissions field -- seeded into defaultDataMap
            // under the role index field -- is folded in the same way every sibling data store
            // folds it, so it is not silently discarded when the script maps role=notebook.roles.
            final List<String> finalRoles = mergeDefaultRoles(roles, defaultDataMap).stream().distinct().collect(Collectors.toList());
            notebooksMap.put(NOTEBOOK_ROLES, finalRoles);

            resultMap.put(NOTEBOOK, notebooksMap);

            crawlerStatsHelper.record(statsKey, StatsAction.PREPARED);

            if (logger.isDebugEnabled()) {
                logger.debug("Prepared notebook data - Fields: {}, URL: {}", notebooksMap.size(), url);
            }

            final String scriptType = getScriptType(paramMap);
            for (final Map.Entry<String, String> entry : scriptMap.entrySet()) {
                final Object convertValue = convertValue(scriptType, entry.getValue(), resultMap);
                if (convertValue != null) {
                    dataMap.put(entry.getKey(), convertValue);
                }
            }

            crawlerStatsHelper.record(statsKey, StatsAction.EVALUATED);

            if (logger.isDebugEnabled()) {
                logger.debug("Final data map prepared for indexing - Fields: {}, URL: {}", dataMap.size(), dataMap.get("url"));
            }

            if (dataMap.get("url") instanceof final String statsUrl) {
                statsKey.setUrl(statsUrl);
            }

            callback.store(localParams, dataMap);
            crawlerStatsHelper.record(statsKey, StatsAction.FINISHED);

            if (logger.isDebugEnabled()) {
                logger.debug("Successfully indexed notebook: {} (ID: {})", notebook.getDisplayName(), notebook.getId());
            }
        } catch (final CrawlingAccessException e) {
            logger.warn("Crawling Access Exception for notebook: {} (ID: {}, URL: {})", notebook.getDisplayName(), notebook.getId(),
                    failureUrlOf(url, notebook), e);
            handleCrawlingException(dataConfig, crawlerStatsHelper, statsKey, failureUrlOf(url, notebook), e);
            if (e instanceof final ContentDownloadException downloadException) {
                throw downloadException;
            }
        } catch (final Throwable t) {
            logger.warn("Processing exception for notebook: {} (ID: {}, URL: {})", notebook.getDisplayName(), notebook.getId(),
                    failureUrlOf(url, notebook), t);
            handleCrawlingThrowable(dataConfig, crawlerStatsHelper, statsKey, failureUrlOf(url, notebook), t);
        } finally {
            crawlerStatsHelper.done(statsKey);
        }
    }

    /**
     * Chooses the value a failed notebook is recorded under in the Failure URL screen.
     *
     * <p>{@code FailureUrlService.store} looks the row up with {@code setUrl_Equal}, so this value
     * is the row key. The notebook's own web URL is the only one of the three that is unique per
     * notebook; the id is unique too but is not a URL an operator can follow, and the display name
     * is not unique at all -- two notebooks that share one would collapse into a single row and an
     * operator would see one failure where there were two.</p>
     *
     * <p>Package-private and static on purpose: it is pure, it is not part of the subclassing
     * surface, and the tests in this package call it directly.</p>
     *
     * @param url the notebook's web URL, or {@code null}/blank when the failure happened before it
     *            was read
     * @param notebook the notebook being processed
     * @return the web URL when there is one, otherwise the notebook id, otherwise its display name
     */
    static String failureUrlOf(final String url, final Notebook notebook) {
        if (StringUtil.isNotBlank(url)) {
            return url;
        }
        if (StringUtil.isNotBlank(notebook.getId())) {
            return notebook.getId();
        }
        return notebook.getDisplayName();
    }

    /**
     * Gets the notebooks.
     *
     * @param client The Microsoft365Client.
     * @param paramMap The data store parameters, read for {@code ignore_error}.
     * @param scope which Graph root the notebooks live under.
     * @param ownerId The user, site or group ID.
     * @param consumer The consumer to process each notebook.
     */
    protected void getNotebooks(final Microsoft365Client client, final DataStoreParams paramMap, final NotebookScope scope,
            final String ownerId, final Consumer<Notebook> consumer) {
        if (logger.isDebugEnabled()) {
            logger.debug("Retrieving notebooks for {} {}", scope, ownerId);
        }

        try {
            NotebookCollectionResponse response = client.getNotebookPage(scope, ownerId);
            while (response != null && response.getValue() != null) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Retrieved {} notebooks for {} {}", response.getValue().size(), scope, ownerId);
                }
                response.getValue().forEach(notebook -> {
                    if (logger.isDebugEnabled()) {
                        logger.debug("Processing notebook: {} (ID: {}) for {} {}", notebook.getDisplayName(), notebook.getId(), scope,
                                ownerId);
                    }
                    consumer.accept(notebook);
                });
                if (StringUtil.isBlank(response.getOdataNextLink())) {
                    break;
                }
                response = client.getNotebookPageByNextLink(scope, ownerId, response.getOdataNextLink());
            }
        } catch (final ApiException e) {
            if (e.getResponseStatusCode() == 404) {
                if (scope == NotebookScope.USER) {
                    // A user without a provisioned personal site 404s here routinely, and USER was never
                    // the path this fix repaired -- logging one line per licensed user buys nothing.
                    if (logger.isDebugEnabled()) {
                        logger.debug("No notebooks found for {} {} (404).", scope, ownerId, e);
                    }
                } else {
                    // SITE and GROUP used to 404 because the request went to the wrong Graph root, so
                    // these stay visible.
                    logger.warn("No notebooks found for {} {} (404).", scope, ownerId);
                }
                return;
            }
            if (e.getResponseStatusCode() == 401) {
                // The only failure here that is about the crawl rather than about this one owner:
                // the token was refused, so every site, user and group in the tenant will be
                // refused too and the crawl can only end with nothing indexed.
                final String message = isAppOnlyRejected(client, e)
                        ? "Microsoft Graph rejected the app-only token for OneNote (" + scope + " " + ownerId
                                + "). The OneNote API stopped accepting app-only tokens on 2025-03-31; configure '"
                                + Microsoft365Client.USERNAME_PARAM + "' and '" + Microsoft365Client.PASSWORD_PARAM
                                + "' on this data config to crawl OneNote with a delegated (app+user) identity."
                        : "Microsoft Graph rejected the credentials configured on this data config (" + scope + " " + ownerId + ").";
                if (!isIgnoreError(paramMap)) {
                    // Reported without the stack trace: it is the same frames for every owner in
                    // the tenant, and the message, not the trace, is what an operator has to act on.
                    throw new DataStoreException(message, e);
                }
                logger.warn("{} Continuing because {} is enabled.", message, IGNORE_ERROR);
                throw e;
            }
            // 403 and 423 stay a per-owner skip. Under delegated authentication "this owner is not
            // visible to the signed-in account" is the normal case, not a fault: user notebooks are
            // only reachable when their owner shared them, and group and site notebooks only where
            // the account is a member or a reader. Anything else is left to the caller, which fails
            // the crawl.
            if (!isSkippableListingError(e)) {
                throw e;
            }
            logger.warn("Failed to retrieve notebooks for {} {}.", scope, ownerId, e);
        }
    }

    /**
     * Whether {@code e} is Microsoft Graph refusing an app-only token for the OneNote API.
     *
     * <p>The OneNote API stopped accepting app-only tokens on 2025-03-31 and answers every
     * {@code /onenote/} request made with one with a 401. The status code alone does not say so --
     * an expired secret or a missing grant is a 401 too -- so this pairs it with the one thing that
     * distinguishes the two: whether the credential this client authenticates with is app-only at
     * all. A delegated credential that gets a 401 has an ordinary credential problem and is left to
     * the generic branch, whose advice ("check the credentials") is the right advice there.</p>
     *
     * @param client the client whose credential produced the token
     * @param e the failure returned by Graph
     * @return true when this is the app-only retirement rather than an ordinary authentication failure
     */
    protected boolean isAppOnlyRejected(final Microsoft365Client client, final ApiException e) {
        return e.getResponseStatusCode() == 401 && !client.isDelegatedAuth();
    }

    /**
     * Checks whether a notebook passes the configured include/exclude filters.
     *
     * <p>Both patterns are matched against the notebook's display name as a <em>full</em> match
     * ({@link java.util.regex.Matcher#matches()}), the same semantics
     * {@link SharePointListDataStore} applies to a list item's title. A notebook with no display
     * name is matched as the empty string rather than bypassing the filters: an operator who set
     * {@code include_pattern} has said what they want indexed, and an unnamed notebook is not it,
     * so such a notebook is excluded by any {@code include_pattern} that does not match {@code ""}
     * and kept under an {@code exclude_pattern} that does not match {@code ""}. A whitespace-only
     * name is treated the same as a missing one: {@code null}, {@code ""} and {@code "   "} are
     * three spellings of the same thing, and a pattern such as {@code .+} must not admit one and
     * reject another. A name with any other character is matched verbatim.</p>
     *
     * @param includePattern the include pattern, or null for no include filtering
     * @param excludePattern the exclude pattern, or null for no exclude filtering
     * @param notebook the notebook to check
     * @return true if the notebook should be crawled, false otherwise
     */
    protected boolean isTargetNotebook(final Pattern includePattern, final Pattern excludePattern, final Notebook notebook) {
        if (includePattern == null && excludePattern == null) {
            return true;
        }
        // A missing name is matched as "" rather than special-cased into an unconditional pass:
        // the configured patterns decide, with the same full-match semantics as every other name.
        // Whitespace-only counts as missing, so that null, "" and "   " -- three spellings of "this
        // notebook has no usable name" -- cannot be told apart by a pattern such as ".+". A name
        // that has other characters is used verbatim, surrounding whitespace included, so no
        // existing pattern changes meaning.
        final String displayName = StringUtil.isBlank(notebook.getDisplayName()) ? StringUtil.EMPTY : notebook.getDisplayName();
        if (includePattern != null && !includePattern.matcher(displayName).matches()) {
            if (logger.isDebugEnabled()) {
                logger.debug("Skipping notebook {}: does not match {}", displayName, INCLUDE_PATTERN);
            }
            return false;
        }
        if (excludePattern != null && excludePattern.matcher(displayName).matches()) {
            if (logger.isDebugEnabled()) {
                logger.debug("Skipping notebook {}: matches {}", displayName, EXCLUDE_PATTERN);
            }
            return false;
        }
        return true;
    }

    /**
     * As {@link #isTargetNotebook}, but also records the decision into the crawl's {@link
     * NotebookFilterStats}, so a crawl where a configured pattern matched no notebooks at all can
     * be reported once instead of not at all.
     *
     * <p>Called from all three scope consumers ({@code storeSiteNotes}, {@code storeUsersNotes},
     * {@code storeGroupsNotes}) instead of {@link #isTargetNotebook} directly. The counters are
     * passed down the call chain rather than stashed in {@code paramMap}: {@code processNotebook}
     * copies {@code paramMap} wholesale into every notebook's script bindings, so anything left
     * there becomes an operator-visible script variable, and these counters are internal
     * bookkeeping.</p>
     *
     * @param filterStats the crawl's notebook include/exclude counters
     * @param includePattern the include pattern, or null for no include filtering
     * @param excludePattern the exclude pattern, or null for no exclude filtering
     * @param notebook the notebook to check
     * @return true if the notebook should be crawled, false otherwise
     */
    protected boolean isTargetNotebookTracked(final NotebookFilterStats filterStats, final Pattern includePattern,
            final Pattern excludePattern, final Notebook notebook) {
        filterStats.recordSeen();
        final boolean target = isTargetNotebook(includePattern, excludePattern, notebook);
        if (target) {
            filterStats.recordAdmitted();
        }
        return target;
    }

    /**
     * Names the notebook filter parameters this configuration actually sets, for the
     * "matched none" warning.
     *
     * <p>Naming both unconditionally would tell an operator who set only {@code exclude_pattern}
     * to go and check an {@code include_pattern} that is not in their configuration.</p>
     *
     * @param paramMap the data store parameters
     * @return {@code "include_pattern"}, {@code "exclude_pattern"} or {@code
     *         "include_pattern/exclude_pattern"}, or null when neither is set
     */
    protected String configuredPatternNames(final DataStoreParams paramMap) {
        final boolean include = StringUtil.isNotBlank(paramMap.getAsString(INCLUDE_PATTERN));
        final boolean exclude = StringUtil.isNotBlank(paramMap.getAsString(EXCLUDE_PATTERN));
        if (include && exclude) {
            return INCLUDE_PATTERN + "/" + EXCLUDE_PATTERN;
        }
        if (include) {
            return INCLUDE_PATTERN;
        }
        if (exclude) {
            return EXCLUDE_PATTERN;
        }
        return null;
    }

    /**
     * Per-crawl counters of the include/exclude filters and of failed downloads, shared across the SITE, USER and GROUP
     * scopes of a single {@link #storeData} call so it can warn exactly once if a configured
     * pattern matched no notebooks anywhere, instead of once per skipped notebook.
     */
    protected static final class NotebookFilterStats {
        private final AtomicInteger seen = new AtomicInteger();
        private final AtomicInteger admitted = new AtomicInteger();
        private final AtomicInteger downloadFailures = new AtomicInteger();
        private final AtomicInteger listingFailures = new AtomicInteger();

        /**
         * Default constructor.
         */
        NotebookFilterStats() {
        }

        /**
         * @return the number of listings which failed
         */
        AtomicInteger listingFailures() {
            return listingFailures;
        }

        private void recordDownloadFailure() {
            downloadFailures.incrementAndGet();
        }

        /**
         * @return the number of notebooks whose content could not be downloaded
         */
        int downloadFailureCount() {
            return downloadFailures.get();
        }

        private void recordSeen() {
            seen.incrementAndGet();
        }

        private void recordAdmitted() {
            admitted.incrementAndGet();
        }

        /**
         * @return the number of notebooks seen (checked against the filter), across every scope
         */
        int seenCount() {
            return seen.get();
        }

        /**
         * @return true if at least one notebook was seen and none of them were admitted
         */
        boolean matchedNothing() {
            return seen.get() > 0 && admitted.get() == 0;
        }
    }

}
