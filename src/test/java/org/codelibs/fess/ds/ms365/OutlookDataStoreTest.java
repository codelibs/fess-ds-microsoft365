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

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.codelibs.fess.Constants;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.ms365.client.GraphMockServer;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.CrawlingInfoHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.script.ScriptEngineFactory;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import okhttp3.mockwebserver.RecordedRequest;

/** Covers {@link OutlookDataStore} against a mock Graph server. */
public class OutlookDataStoreTest extends UnitDsTestCase {

    private static final String UPN = "Taro.Yamada@contoso.com";

    private SystemHelper systemHelper;

    private PermissionHelper permissionHelper;

    private CapturingFailureUrlService failures;

    private GraphMockServer server;

    private final TestCallback callback = new TestCallback();

    private int clientsCreated;

    private OutlookDataStore dataStore;

    @Override
    public void setUp(final TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        systemHelper = new SystemHelper();
        ComponentUtil.register(systemHelper, "systemHelper");
        permissionHelper = new PermissionHelper() {
            {
                this.systemHelper = OutlookDataStoreTest.this.systemHelper;
            }
        };
        ComponentUtil.register(permissionHelper, "permissionHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new CrawlingInfoHelper() {
            @Override
            public Date getDocumentExpires(final CrawlingConfig config) {
                return null;
            }
        }, "crawlingInfoHelper");
        final ScriptEngineFactory scriptEngineFactory = new ScriptEngineFactory();
        scriptEngineFactory.add(Constants.LEGACY_SCRIPT, (template, resultMap) -> evaluate(template, resultMap));
        ComponentUtil.register(scriptEngineFactory, "scriptEngineFactory");
        failures = CapturingFailureUrlService.empty();
        server = new GraphMockServer();
        dataStore = newDataStore();
    }

    @Override
    protected void tearDown(final TestInfo testInfo) throws Exception {
        server.close();
        super.tearDown(testInfo);
    }

    @Test
    public void test_storeData_indexesTheMessagesOfAMailbox() throws Exception {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(server.url("/users/oid-1/messages?$skip=50"),
                message("m1", "inbox", "html", "<html><body><style>p{color:red}</style><p>Hello <b>world</b></p></body></html>"),
                message("m2", "junk-id", "text", "junk"),
                message("m3", "inbox", "text", "draft").replace("\"isDraft\":false", "\"isDraft\":true")));
        server.enqueueJson(page(null, message("m4", "deleted-id", "text", "deleted"), message("m5", "sent", "text", "a < b and c > d")));

        crawl(params("mailboxes", UPN), List.of());

        assertEquals("drafts, junk and deleted items must be skipped", 2, callback.documents.size());
        final Map<String, Object> first = callback.documents.get(0);
        assertEquals("subject of m1", first.get("title"));
        final String content = (String) first.get("content");
        assertTrue(content, content.contains("Hello world"));
        assertFalse(content, content.contains("<") || content.contains("color:red"));
        assertEquals("https://outlook.office365.com/owa/?ItemID=m1", first.get("url"));
        assertEquals("Hanako <hanako@contoso.com>", first.get("from"));
        assertEquals("Taro <taro@contoso.com>, jiro@contoso.com", first.get("to"));
        assertEquals("", first.get("cc"));
        assertEquals(UPN, first.get("mailbox"));
        assertEquals("m1", first.get("id"));
        assertEquals(OffsetDateTime.parse("2026-01-02T03:04:05Z"), first.get("created"));
        assertEquals(OffsetDateTime.parse("2026-01-02T03:04:06Z"), first.get("last_modified"));
        assertEquals("a text body is kept as it is", "a < b and c > d", callback.documents.get(1).get("content"));
        assertEquals("the owner, by object id and by user principal name with its case",
                List.of(systemHelper.getSearchRoleByUser("oid-1"), systemHelper.getSearchRoleByUser(UPN)),
                callback.documents.get(0).get(roleField()));
        assertTrue(failures.getStoredFailures().isEmpty());
    }

    @Test
    public void test_storeData_requests() throws Exception {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(server.url("/users/oid-1/messages?$skip=50")));
        server.enqueueJson(page(null));

        crawl(params("mailboxes", UPN), List.of());

        assertEquals(5, server.requestCount());
        final String userPath = server.takePath();
        assertTrue(userPath, userPath.startsWith("/users/Taro.Yamada%40contoso.com?") && userPath.contains("userPrincipalName"));
        assertPrefer(server.takeRequest(), "/users/oid-1/mailFolders/junkemail");
        assertPrefer(server.takeRequest(), "/users/oid-1/mailFolders/deleteditems");
        final RecordedRequest first = server.takeRequest();
        assertPrefer(first, "/users/oid-1/messages?");
        final String query = java.net.URLDecoder.decode(first.getPath(), StandardCharsets.UTF_8);
        assertTrue(query, query.contains("$top=50"));
        assertTrue(query, query.contains("$orderby=receivedDateTime asc"));
        for (final String property : List.of("id", "subject", "from", "toRecipients", "ccRecipients", "body", "parentFolderId", "isDraft",
                "webLink", "receivedDateTime", "sentDateTime", "createdDateTime", "lastModifiedDateTime")) {
            assertTrue(property + " must be selected: " + query, query.matches(".*[=,]" + property + "([,&].*)?"));
        }
        final RecordedRequest next = server.takeRequest();
        assertPrefer(next, "/users/oid-1/messages?");
        assertTrue(next.getPath(), next.getPath().contains("skip=50"));
    }

    @Test
    public void test_storeData_addsDefaultPermissionsAndThePermissionsOfTheDataConfig() throws Exception {
        enqueueMailbox("oid-2", "info@contoso.com");
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body")));
        final DataStoreParams params = params("mailboxes", "info@contoso.com");
        params.put("default_permissions", "{group}support,{user}" + "info@contoso.com");

        crawl(params, List.of("Rsales"));

        assertEquals("a shared mailbox gets the roles of its own account and what is configured, nothing else",
                List.of(systemHelper.getSearchRoleByUser("oid-2"), systemHelper.getSearchRoleByUser("info@contoso.com"),
                        permissionHelper.encode("{group}support"), "Rsales"),
                callback.documents.get(0).get(roleField()));
    }

    @Test
    public void test_storeData_refusesAGuestRoleBeforeAnyRequest() {
        final String guest = permissionHelper.encode("{role}guest");
        final DataStoreException fromConfig = assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of(guest)));
        assertTrue(fromConfig.getMessage(), fromConfig.getMessage().contains("{role}guest"));

        final DataStoreParams params = params("mailboxes", UPN);
        params.put("default_permissions", "{role}guest");
        assertThrows(DataStoreException.class, () -> crawl(params, List.of()));

        assertEquals(0, server.requestCount());
        assertEquals(0, clientsCreated);
    }

    @Test
    public void test_storeData_configurationErrorsBeforeAnyRequest() {
        for (final DataStoreParams params : List.of(params(), params("mailboxes", " , "))) {
            final DataStoreException e = assertThrows(DataStoreException.class, () -> crawl(params, List.of()));
            assertTrue(e.getMessage(), e.getMessage().contains("mailboxes"));
        }
        for (final String name : List.of("username", "password")) {
            final DataStoreParams params = params("mailboxes", UPN);
            params.put(name, "x");
            final DataStoreException e = assertThrows(DataStoreException.class, () -> crawl(params, List.of()));
            assertTrue(e.getMessage(), e.getMessage().contains(name));
        }
        assertEquals(0, clientsCreated);
    }

    @Test
    public void test_storeData_aForbiddenMailboxFailsTheCrawlAndTheOthersAreRead() throws Exception {
        server.enqueueJson(user("oid-9", "closed@contoso.com"));
        server.enqueueJson("{\"id\":\"junk-id\"}");
        server.enqueueJson("{\"id\":\"deleted-id\"}");
        server.enqueueStatus(403, null);
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body")));

        final DataStoreException e =
                assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", "closed@contoso.com, " + UPN), List.of()));

        assertTrue(e.getMessage(), e.getMessage().contains("closed@contoso.com"));
        assertEquals(1, callback.documents.size());
        assertEquals(List.of("https://graph.microsoft.com/v1.0/users/closed@contoso.com"), failureUrls());
    }

    @Test
    public void test_storeData_aFailedFolderLookupReadsNoMessage() throws Exception {
        server.enqueueJson(user("oid-1", UPN));
        server.enqueueJson("{\"id\":\"junk-id\"}");
        server.enqueueStatus(404, null);

        assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of()));

        assertEquals(3, server.requestCount());
        assertEquals(1, failureUrls().size());
    }

    @Test
    public void test_storeData_aFolderWithoutAnIdReadsNoMessage() {
        server.enqueueJson(user("oid-1", UPN));
        server.enqueueJson("{}");

        assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of()));

        assertEquals(2, server.requestCount());
    }

    @Test
    public void test_storeData_aFailedLaterPageFailsTheCrawl() throws Exception {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(server.url("/users/oid-1/messages?$skip=50"), message("m1", "inbox", "text", "body")));
        server.enqueueStatus(403, null);

        assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of()));

        assertEquals(1, callback.documents.size());
        assertEquals(1, failureUrls().size());
    }

    @Test
    public void test_storeData_aUserWithoutAPrincipalNameIsNotRead() {
        server.enqueueJson("{\"id\":\"oid-1\"}");

        assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of()));

        assertEquals(1, server.requestCount());
        assertEquals(1, failureUrls().size());
    }

    @Test
    public void test_storeData_aMessageWithoutAWebLinkIsAFailure() {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body").replace("\"webLink\"", "\"unused\""),
                message("m2", "inbox", "text", "body")));

        final DataStoreException e = assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of()));

        assertTrue(e.getMessage(), e.getMessage().contains("1 message"));
        assertEquals(1, callback.documents.size());
        assertEquals(List.of("https://graph.microsoft.com/v1.0/users/" + UPN + "/messages/m1"), failureUrls());
    }

    @Test
    public void test_storeData_aMessageWhichCannotBeIndexedFailsTheCrawl() {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body"), message("m2", "inbox", "text", "body")));
        callback.failOn = "https://outlook.office365.com/owa/?ItemID=m1";

        assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of()));

        assertEquals(1, callback.documents.size());
        assertEquals(List.of(callback.failOn), failureUrls());
    }

    @Test
    public void test_storeData_aDocumentWithoutRolesIsNotIndexed() {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body")));
        final Map<String, String> script = script();
        script.remove(roleField());

        assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN), List.of(), script));

        assertTrue(callback.documents.isEmpty());
        assertEquals(1, failureUrls().size());
    }

    @Test
    public void test_storeData_withoutARoleScriptThePermissionsOfTheDataConfigApply() {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body")));
        final Map<String, String> script = script();
        script.remove(roleField());

        crawl(params("mailboxes", UPN), List.of("Rsales"), script);

        assertEquals(List.of("Rsales"), callback.documents.get(0).get(roleField()));
    }

    @Test
    public void test_storeData_retriesAThrottledRequest() {
        enqueueMailbox("oid-1", UPN);
        server.enqueueStatus(429, "1");
        server.enqueueJson(page(null, message("m1", "inbox", "text", "body")));

        crawl(params("mailboxes", UPN), List.of());

        assertEquals(1, callback.documents.size());
        assertEquals(5, server.requestCount());
    }

    @Test
    public void test_storeData_stops() {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(server.url("/users/oid-1/messages?$skip=50"), message("m1", "inbox", "text", "body"),
                message("m2", "inbox", "text", "body")));
        callback.afterStore = () -> dataStore.stop();

        final DataStoreException e =
                assertThrows(DataStoreException.class, () -> crawl(params("mailboxes", UPN + ",other@contoso.com"), List.of()));

        assertTrue(e.getMessage(), e.getMessage().contains("stopped"));
        assertEquals(1, callback.documents.size());
        assertEquals(4, server.requestCount());
        assertTrue(failureUrls().isEmpty());
    }

    @Test
    public void test_store_keepsNoExpiredDocumentsUnlessConfigured() {
        assertEquals("false", keepExpiresDocs("mailboxes=a@contoso.com"));
        assertEquals("true", keepExpiresDocs("keep_expires_docs=true"));
    }

    @Test
    public void test_exampleSettings() throws Exception {
        enqueueMailbox("oid-1", UPN);
        server.enqueueJson(page(null, message("m1", "inbox", "text", "the body")));
        final DataStoreParams params = new DataStoreParams();
        final Map<String, String> example = template("parameters.txt");
        assertEquals(List.of("tenant", "client_id", "client_secret", "mailboxes", "default_permissions"), List.copyOf(example.keySet()));
        example.forEach(params::put);
        params.put("mailboxes", UPN);

        crawl(params, List.of(), template("script.txt"));

        final Map<String, Object> document = callback.documents.get(0);
        assertEquals("subject of m1", document.get("title"));
        assertEquals("Hanako <hanako@contoso.com>\nTaro <taro@contoso.com>, jiro@contoso.com\n\nthe body", document.get("content"));
        assertEquals("https://outlook.office365.com/owa/?ItemID=m1", document.get("url"));
        assertEquals(2, ((List<?>) document.get(roleField())).size());
    }

    private String keepExpiresDocs(final String handlerParameter) {
        final DataConfig dataConfig = new DataConfig();
        dataConfig.setHandlerParameter(handlerParameter);
        dataConfig.setHandlerScript("");
        dataConfig.setBoost(1.0f);
        final OutlookDataStore store = new OutlookDataStore() {
            @Override
            protected void storeData(final DataConfig config, final IndexUpdateCallback indexUpdateCallback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {
                // only the parameters are of interest
            }
        };
        final DataStoreParams initParamMap = new DataStoreParams();
        store.store(dataConfig, callback, initParamMap);
        return initParamMap.getAsString("keep_expires_docs");
    }

    private OutlookDataStore newDataStore() {
        return new OutlookDataStore() {
            @Override
            protected Microsoft365Client createClient(final DataStoreParams paramMap) {
                clientsCreated++;
                return new MockServerClient(server);
            }
        };
    }

    private static final class MockServerClient extends Microsoft365Client {
        MockServerClient(final GraphMockServer server) {
            super(credentials());
            this.client = server.newGraphClient();
        }

        private static DataStoreParams credentials() {
            final DataStoreParams params = new DataStoreParams();
            params.put("tenant", "dummy-tenant");
            params.put("client_id", "dummy-client-id");
            params.put("client_secret", "dummy-client-secret");
            return params;
        }
    }

    private void crawl(final DataStoreParams params, final List<String> permissions) {
        crawl(params, permissions, script());
    }

    private void crawl(final DataStoreParams params, final List<String> permissions, final Map<String, String> script) {
        final Map<String, Object> defaultDataMap = new LinkedHashMap<>();
        defaultDataMap.put(roleField(), new ArrayList<>(permissions));
        dataStore.storeData(new DataConfig(), callback, params, script, defaultDataMap);
    }

    private Map<String, String> script() {
        final Map<String, String> script = new LinkedHashMap<>();
        for (final String name : List.of("title", "content", "from", "to", "cc", "mailbox", "id")) {
            script.put(name, "mail." + name);
        }
        script.put("url", "mail.web_url");
        script.put("created", "mail.created_date_time");
        script.put("last_modified", "mail.last_modified_date_time");
        script.put(roleField(), "mail.roles");
        return script;
    }

    private static Object evaluate(final String template, final Map<String, Object> resultMap) {
        if (template.contains("+")) {
            final StringBuilder builder = new StringBuilder();
            for (final String part : template.split("\\+")) {
                final String term = part.trim();
                builder.append("\"\\n\"".equals(term) ? "\n" : evaluate(term, resultMap));
            }
            return builder.toString();
        }
        Object value = resultMap;
        for (final String name : template.split("\\.")) {
            if (!(value instanceof Map)) {
                return null;
            }
            value = ((Map<?, ?>) value).get(name);
        }
        return value;
    }

    private Map<String, String> template(final String name) throws IOException {
        final Map<String, String> map = new LinkedHashMap<>();
        try (InputStream in = getClass().getResourceAsStream("/fess_ds_template/OutlookDataStore/" + name)) {
            for (final String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                final int pos = line.indexOf('=');
                map.put(line.substring(0, pos), line.substring(pos + 1));
            }
        }
        return map;
    }

    private static String roleField() {
        return ComponentUtil.getFessConfig().getIndexFieldRole();
    }

    private static DataStoreParams params(final String... keyValues) {
        final DataStoreParams params = new DataStoreParams();
        for (int i = 0; i + 1 < keyValues.length; i += 2) {
            params.put(keyValues[i], keyValues[i + 1]);
        }
        return params;
    }

    private List<String> failureUrls() {
        return failures.getStoredFailures().stream().map(CapturingFailureUrlService.StoredFailure::url).toList();
    }

    private void assertPrefer(final RecordedRequest request, final String path) {
        assertTrue(request.getPath() + " must start with " + path, request.getPath().startsWith(path));
        final String prefer = String.join(", ", request.getHeaders().values("Prefer"));
        assertTrue(path + ": " + prefer, prefer.contains("IdType=\"ImmutableId\""));
        assertTrue(path + ": " + prefer, prefer.contains("outlook.body-content-type=\"text\""));
    }

    private void enqueueMailbox(final String id, final String principalName) {
        server.enqueueJson(user(id, principalName));
        server.enqueueJson("{\"id\":\"junk-id\"}");
        server.enqueueJson("{\"id\":\"deleted-id\"}");
    }

    private static String user(final String id, final String principalName) {
        return "{\"id\":\"" + id + "\",\"userPrincipalName\":\"" + principalName + "\"}";
    }

    private static String page(final String nextLink, final String... messages) {
        return "{" + (nextLink == null ? "" : "\"@odata.nextLink\":\"" + nextLink + "\",") + "\"value\":[" + String.join(",", messages)
                + "]}";
    }

    private static String message(final String id, final String folderId, final String contentType, final String content) {
        return "{\"id\":\"" + id + "\",\"subject\":\"subject of " + id + "\",\"parentFolderId\":\"" + folderId
                + "\",\"isDraft\":false,\"webLink\":\"https://outlook.office365.com/owa/?ItemID=" + id + "\","
                + "\"from\":{\"emailAddress\":{\"name\":\"Hanako\",\"address\":\"hanako@contoso.com\"}},"
                + "\"toRecipients\":[{\"emailAddress\":{\"name\":\"Taro\",\"address\":\"taro@contoso.com\"}},"
                + "{\"emailAddress\":{\"address\":\"jiro@contoso.com\"}}],\"ccRecipients\":[],"
                + "\"receivedDateTime\":\"2026-01-02T03:04:04Z\",\"sentDateTime\":\"2026-01-02T03:04:03Z\","
                + "\"createdDateTime\":\"2026-01-02T03:04:05Z\",\"lastModifiedDateTime\":\"2026-01-02T03:04:06Z\","
                + "\"body\":{\"contentType\":\"" + contentType + "\",\"content\":\"" + content + "\"}}";
    }

    private static final class TestCallback implements IndexUpdateCallback {
        private final List<Map<String, Object>> documents = new ArrayList<>();
        private String failOn;
        private Runnable afterStore = () -> {};

        @Override
        public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
            if (failOn != null && failOn.equals(dataMap.get("url"))) {
                throw new IllegalStateException("cannot index");
            }
            documents.add(new LinkedHashMap<>(dataMap));
            afterStore.run();
        }

        @Override
        public long getExecuteTime() {
            return 0;
        }

        @Override
        public long getDocumentSize() {
            return documents.size();
        }

        @Override
        public void commit() {
            // nothing to flush
        }
    }
}
