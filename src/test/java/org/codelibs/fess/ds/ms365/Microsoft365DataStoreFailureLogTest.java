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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client;
import org.codelibs.fess.ds.ms365.client.NotebookScope;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.microsoft.graph.models.ChatMessage;
import com.microsoft.graph.models.Drive;
import com.microsoft.graph.models.DriveItem;
import com.microsoft.graph.models.ExternalLink;
import com.microsoft.graph.models.FieldValueSet;
import com.microsoft.graph.models.ListInfo;
import com.microsoft.graph.models.ListItem;
import com.microsoft.graph.models.Notebook;
import com.microsoft.graph.models.NotebookLinks;
import com.microsoft.graph.models.Site;
import com.microsoft.graph.models.SitePage;

/**
 * Pins what the six data stores write to the log when one document fails: the value the failure URL
 * record is stored under and the exception, never the field values of the data map.
 *
 * <p>Every case seeds the data map with a marker through {@code defaultDataMap} and makes
 * {@code callback.store} fail, once for each of the two catch arms.</p>
 */
public class Microsoft365DataStoreFailureLogTest extends UnitDsTestCase {

    private static final String SECRET = "SECRET-MARKER";

    private static final String SITE_URL = "https://example.sharepoint.com/sites/site-1";

    @Override
    public void setUp(final TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        final SystemHelper systemHelper = new SystemHelper();
        ComponentUtil.register(systemHelper, "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        final TestablePermissionHelper permissionHelper = new TestablePermissionHelper();
        permissionHelper.useSystemHelper(systemHelper);
        ComponentUtil.register(permissionHelper, "permissionHelper");
    }

    @Test
    public void test_processDriveItem_logsNoFieldValueOfAFailedItem() {
        final OneDriveDataStore dataStore = new OneDriveDataStore() {
            @Override
            protected List<String> getDriveItemPermissions(final Microsoft365Client client, final String driveId, final DriveItem item,
                    final DataStoreParams paramMap) {
                return new ArrayList<>();
            }

            @Override
            protected String getDriveItemContents(final Microsoft365Client client, final String driveId, final DriveItem item,
                    final long maxContentLength, final boolean ignoreError) {
                return "content";
            }
        };

        final Map<String, Object> configMap = new HashMap<>();
        configMap.put(OneDriveDataStore.IGNORE_FOLDER, Boolean.FALSE);
        configMap.put(OneDriveDataStore.IGNORE_ERROR, Boolean.FALSE);
        configMap.put(OneDriveDataStore.SUPPORTED_MIMETYPES, new String[] { ".*" });
        configMap.put(OneDriveDataStore.MAX_CONTENT_LENGTH, Long.valueOf(1000000L));

        final Drive drive = new Drive();
        drive.setId("drive-1");
        final DriveItem item = new DriveItem();
        item.setId("item-1");
        item.setName("item-1.txt");
        item.setWebUrl("https://example.com/item-1");

        assertOnlyTheIdentifierIsLogged(OneDriveDataStore.class, item.getWebUrl(), callback -> dataStore.processDriveItem(new DataConfig(),
                callback, configMap, new DataStoreParams(), Collections.emptyMap(), secretDataMap(), null, drive, item, new ArrayList<>()));
    }

    @Test
    public void test_processNotebook_logsNoFieldValueOfAFailedNotebook() {
        final OneNoteDataStore dataStore = new OneNoteDataStore();
        final Microsoft365Client client = mock(Microsoft365Client.class);
        when(client.getNotebookContent(NotebookScope.USER, "user-1", "notebook-1")).thenReturn("content");

        final Notebook notebook = new Notebook();
        notebook.setId("notebook-1");
        notebook.setDisplayName("Notebook");
        final NotebookLinks links = new NotebookLinks();
        final ExternalLink webUrl = new ExternalLink();
        webUrl.setHref("https://example.com/notebook-1");
        links.setOneNoteWebUrl(webUrl);
        notebook.setLinks(links);

        assertOnlyTheIdentifierIsLogged(OneNoteDataStore.class, webUrl.getHref(),
                callback -> dataStore.processNotebook(new DataConfig(), callback, new DataStoreParams(), Collections.emptyMap(),
                        secretDataMap(), client, NotebookScope.USER, "user-1", notebook, Collections.emptyList()));
    }

    @Test
    public void test_storeDocumentLibrary_logsNoFieldValueOfAFailedLibrary() {
        final SharePointDocLibDataStore dataStore = new SharePointDocLibDataStore() {
            @Override
            protected List<String> getDrivePermissions(final Microsoft365Client client, final String driveId,
                    final DataStoreParams paramMap) {
                return new ArrayList<>();
            }
        };

        final Drive drive = new Drive();
        drive.setId("drive-1");
        drive.setName("Documents");
        drive.setWebUrl(SITE_URL + "/Documents");
        final Site site = site();

        assertOnlyTheIdentifierIsLogged(SharePointDocLibDataStore.class, drive.getWebUrl(),
                callback -> dataStore.storeDocumentLibrary(new DataConfig(), callback, new HashMap<>(), new DataStoreParams(),
                        Collections.emptyMap(), secretDataMap(), null, site, drive));
    }

    @Test
    public void test_processListItem_logsNoFieldValueOfAFailedItem() {
        final SharePointListDataStore dataStore = new SharePointListDataStore();

        final ListInfo info = new ListInfo();
        info.setTemplate("genericList");
        final com.microsoft.graph.models.List list = new com.microsoft.graph.models.List();
        list.setId("list-1");
        list.setDisplayName("List");
        list.setWebUrl(SITE_URL + "/Lists/List");
        list.setList(info);

        final ListItem item = new ListItem();
        item.setId("item-1");
        item.setWebUrl(SITE_URL + "/Lists/List/item-1");
        final FieldValueSet fields = new FieldValueSet();
        final Map<String, Object> additionalData = new HashMap<>();
        additionalData.put("Title", "Title");
        fields.setAdditionalData(additionalData);
        item.setFields(fields);

        final Map<String, Object> configMap = new LinkedHashMap<>();
        configMap.put(SharePointListDataStore.IGNORE_ERROR, Boolean.FALSE);
        final Site site = site();

        assertOnlyTheIdentifierIsLogged(SharePointListDataStore.class, item.getWebUrl(),
                callback -> dataStore.processListItem(new DataConfig(), callback, configMap, new DataStoreParams(), Collections.emptyMap(),
                        secretDataMap(), null, site, list, item, List.of()));
    }

    @Test
    public void test_processPage_logsNoFieldValueOfAFailedPage() {
        final SharePointPageDataStore dataStore = new SharePointPageDataStore();
        final Microsoft365Client client = mock(Microsoft365Client.class);

        final SitePage page = new SitePage();
        page.setId("page-1");
        page.setTitle("Page");
        page.setWebUrl(SITE_URL + "/SitePages/page-1.aspx");
        when(client.getPageWithContent("site-1", "page-1")).thenReturn(page);
        final Site site = site();

        assertOnlyTheIdentifierIsLogged(SharePointPageDataStore.class, page.getWebUrl(), callback -> dataStore.processPage(new DataConfig(),
                callback, new LinkedHashMap<>(), new DataStoreParams(), Collections.emptyMap(), secretDataMap(), client, site, page));
    }

    @Test
    public void test_processChatMessage_logsNoFieldValueOfAFailedMessage() {
        final TeamsDataStore dataStore = new TeamsDataStore();

        final DataStoreParams paramMap = new DataStoreParams();
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put("ignore_system_events", dataStore.isIgnoreSystemEvents(paramMap));
        configMap.put("append_attachment", Boolean.FALSE);
        configMap.put("title_dateformat", dataStore.getTitleDateformat(paramMap));
        configMap.put("title_timezone_offset", dataStore.getTitleTimezone(paramMap));

        final ChatMessage message = new ChatMessage();
        message.setId("message-1");
        message.setCreatedDateTime(OffsetDateTime.parse("2026-06-01T00:00:00Z"));
        message.setWebUrl("https://teams.microsoft.com/l/message/message-1");

        assertOnlyTheIdentifierIsLogged(TeamsDataStore.class, message.getWebUrl(),
                callback -> dataStore.processChatMessage(new DataConfig(), callback, configMap, paramMap, Collections.emptyMap(),
                        secretDataMap(), new ArrayList<>(), message, map -> {}, null));
    }

    /**
     * Fails the store of one document with each kind of exception and checks the single warning
     * that follows.
     *
     * @param loggerClass the data store whose log is captured
     * @param failureUrl the value the failure URL record must be stored under
     * @param process runs the data store on one document with the given callback
     */
    private void assertOnlyTheIdentifierIsLogged(final Class<?> loggerClass, final String failureUrl,
            final Consumer<IndexUpdateCallback> process) {
        for (final RuntimeException failure : List.of(new CrawlingAccessException("not accessible"),
                new IllegalStateException("rejected"))) {
            final CapturingFailureUrlService failureUrlService = CapturingFailureUrlService.empty();
            final IndexUpdateCallback callback = mock(IndexUpdateCallback.class, invocation -> {
                if ("store".equals(invocation.getMethod().getName())) {
                    throw failure;
                }
                return null;
            });

            final List<LogEvent> events = captureWarnings(loggerClass, () -> process.accept(callback));

            assertEquals(1, failureUrlService.getStoredFailures().size());
            assertEquals(failureUrl, failureUrlService.getStoredFailures().get(0).url());
            final List<String> messages = events.stream().map(e -> e.getMessage().getFormattedMessage()).collect(Collectors.toList());
            assertEquals("one warning for one failed document, got " + messages, 1, events.size());
            assertFalse("a field value reached the log: " + messages, messages.get(0).contains(SECRET));
            assertTrue("the warning must name the document: " + messages, messages.get(0).contains(failureUrl));
            assertEquals(Level.WARN, events.get(0).getLevel());
            assertSame("the exception must stay attached", failure, events.get(0).getThrown());
        }
    }

    private static List<LogEvent> captureWarnings(final Class<?> loggerClass, final Runnable action) {
        final List<LogEvent> events = Collections.synchronizedList(new ArrayList<>());
        final org.apache.logging.log4j.core.Logger coreLogger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(loggerClass);
        final AbstractAppender appender = new AbstractAppender("test-ms365-failure-log-capture", null, null, false, Property.EMPTY_ARRAY) {
            @Override
            public void append(final LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    events.add(event.toImmutable());
                }
            }
        };
        appender.start();
        coreLogger.addAppender(appender);
        try {
            action.run();
        } finally {
            coreLogger.removeAppender(appender);
            appender.stop();
        }
        return events;
    }

    private static Map<String, Object> secretDataMap() {
        final Map<String, Object> dataMap = new HashMap<>();
        dataMap.put("content", SECRET);
        return dataMap;
    }

    private static Site site() {
        final Site site = new Site();
        site.setId("site-1");
        site.setDisplayName("Site");
        site.setWebUrl(SITE_URL);
        return site;
    }

    /** Exposes the {@code @Resource}-injected helper field, which plain registration leaves empty. */
    private static final class TestablePermissionHelper extends PermissionHelper {
        void useSystemHelper(final SystemHelper systemHelper) {
            this.systemHelper = systemHelper;
        }
    }
}
