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
package org.codelibs.fess.ds.ms365.client;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Locale;

import org.codelibs.fess.ds.ms365.ContentDownloadException;
import org.codelibs.fess.ds.ms365.UnitDsTestCase;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.microsoft.graph.models.ChatMessageAttachment;
import com.microsoft.kiota.ApiException;

/**
 * Covers which Graph path each notebook scope resolves to.
 *
 * <p>Site and group notebooks used to be requested by concatenating "sites/" or
 * "groups/" onto the id and passing it where a user id was expected, so every
 * request went to /users/sites%2F... and came back 404. The 404 was logged at
 * debug level, so both crawlers reported success with nothing indexed.</p>
 *
 * <p>Listing notebooks was not the only place with this bug: sections, pages and
 * page content all branched the same way, so the full-chain tests below drive
 * {@link Microsoft365Client#getNotebookContent(NotebookScope, String, String)} all
 * the way through to the page-content request, not just the first hop.</p>
 *
 * <p>This extends {@link UnitDsTestCase} (rather than being a bare JUnit test, like
 * the sibling {@code Microsoft365ClientMockTest}) because without a real container,
 * {@code getPageContents}'s catch block itself throws when it calls {@code
 * ComponentUtil.getFessConfig()} to decide whether to swallow the original failure,
 * and the chain never completes. Note {@code UnitDsTestCase} redeclares JUnit4-style
 * {@code assertTrue}/{@code assertEquals}/{@code assertFalse} overloads (message
 * first) that shadow the statically-imported JUnit5 ones, so this class follows that
 * same message-first convention rather than importing {@code Assertions.assertTrue}
 * et al.</p>
 *
 * <p><b>What the full-chain tests below do not cover:</b> {@code extractorFactory} is
 * not defined in {@code test_app.xml} (only {@code convention.xml}, {@code
 * lastaflute.xml} and {@code fileTypeHelper} are), so {@code
 * ComponentUtil.getExtractorFactory()} throws {@code ComponentNotFoundException}.
 * That gets swallowed by {@code isCrawlerIgnoreContentException()}'s default of
 * {@code true}, so {@code getPageContents} always falls back to returning just the
 * page title, and the page-content HTTP body below is never read or extracted. (An
 * earlier version of this test also registered a {@code tikaExtractor} component,
 * hoping to make extraction succeed; it does nothing, because the lookup that fails
 * is for {@code extractorFactory} itself, not for an extractor by name -- removed
 * rather than left in as dead setup that implies extraction is covered.) What these
 * tests genuinely pin is the request path at each hop (sections, pages, page
 * content), which is decided before extraction runs; see the comments at each
 * fixture below.</p>
 */
public class Microsoft365ClientOneNoteTest extends UnitDsTestCase {

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void tearDown(final TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    private static DataStoreParams dummyParams() {
        final DataStoreParams params = new DataStoreParams();
        params.put("tenant", "dummy-tenant");
        params.put("client_id", "dummy-client-id");
        params.put("client_secret", "dummy-client-secret");
        return params;
    }

    private static final String NOTEBOOKS_JSON = "{\"value\":[{\"id\":\"nb1\",\"displayName\":\"Notebook One\"}]}";

    private static final String NO_VALUES = "{\"value\":[]}";

    @Test
    public void test_getNotebookPage_siteScopeUsesSitesPath() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            mock.enqueueJson(NOTEBOOKS_JSON);
            client.client = mock.newGraphClient();

            client.getNotebookPage(NotebookScope.SITE, "site-1");

            final String path = mock.takePath();
            assertTrue("site notebooks must come from /sites/, got " + path, path.startsWith("/sites/site-1/onenote/notebooks"));
        }
    }

    @Test
    public void test_getNotebookPage_groupScopeUsesGroupsPath() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            mock.enqueueJson(NOTEBOOKS_JSON);
            client.client = mock.newGraphClient();

            client.getNotebookPage(NotebookScope.GROUP, "group-1");

            final String path = mock.takePath();
            assertTrue("group notebooks must come from /groups/, got " + path, path.startsWith("/groups/group-1/onenote/notebooks"));
        }
    }

    @Test
    public void test_getNotebookPage_userScopeUsesUsersPath() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            mock.enqueueJson(NOTEBOOKS_JSON);
            client.client = mock.newGraphClient();

            client.getNotebookPage(NotebookScope.USER, "user-1");

            final String path = mock.takePath();
            assertTrue("user notebooks must come from /users/, got " + path, path.startsWith("/users/user-1/onenote/notebooks"));
        }
    }

    @Test
    public void test_getNotebookPage_neverEncodesScopeIntoTheOwnerId() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            mock.enqueueJson(NOTEBOOKS_JSON);
            client.client = mock.newGraphClient();

            client.getNotebookPage(NotebookScope.SITE, "site-1");

            final String path = mock.takePath();
            assertEquals("the scope must not be smuggled into the id: " + path, -1, path.indexOf("sites%2F"));
            assertEquals("site notebooks must not be requested as a user: " + path, -1, path.indexOf("/users/sites"));
        }
    }

    @Test
    public void test_getNotebookContent_siteScopeUsesSitesPath() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            // sections for the notebook, then no pages for that section
            mock.enqueueJson("{\"value\":[{\"id\":\"sec1\",\"displayName\":\"Section One\"}]}");
            mock.enqueueJson(NO_VALUES);
            mock.enqueueJson(NO_VALUES);
            client.client = mock.newGraphClient();

            client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1");

            final String sectionsPath = mock.takePath();
            assertTrue("sections must follow the same scope as the notebook, got " + sectionsPath,
                    sectionsPath.startsWith("/sites/site-1/onenote/notebooks/nb1/sections"));
        }
    }

    /**
     * Drives {@code getNotebookContent} all the way through sections, pages and page
     * content for a SITE-scoped notebook, asserting every hop's request path. The
     * previous test above only reached the sections call (its second fixture answered
     * with zero pages), which is exactly the gap that let the SITE/GROUP branches of
     * {@code getPages} and {@code getPageContents} go untested.
     *
     * <p>This does not verify content extraction -- see the class javadoc.</p>
     */
    @Test
    public void test_getNotebookContent_siteScopeFullChainUsesSitesPathThroughout() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            mock.enqueueJson("{\"value\":[{\"id\":\"sec1\",\"displayName\":\"Section One\"}]}");
            mock.enqueueJson("{\"value\":[{\"id\":\"page1\",\"title\":\"Page One\"}]}");
            // The body is never asserted on: extractorFactory is not defined in test_app.xml, so
            // ComponentUtil.getExtractorFactory() throws and getPageContents swallows it
            // (isCrawlerIgnoreContentException defaults to true), returning just the title. What
            // this test pins is the request path at each hop, which is decided before extraction
            // runs. The text below is deliberately not something a passing assertion would match.
            mock.enqueueContent("text/html", "<html><body>UNASSERTED-EXTRACTION-NOT-EXERCISED</body></html>");
            mock.enqueueJson(NO_VALUES);
            client.client = mock.newGraphClient();

            final String content = client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1");

            assertEquals("sections, pages, page content and section groups must each be requested once", 4, mock.requestCount());

            final String sectionsPath = mock.takePath();
            assertTrue("sections must come from /sites/, got " + sectionsPath,
                    sectionsPath.startsWith("/sites/site-1/onenote/notebooks/nb1/sections"));

            final String pagesPath = mock.takePath();
            assertTrue("pages must come from /sites/, got " + pagesPath, pagesPath.startsWith("/sites/site-1/onenote/sections/sec1/pages"));
            assertFalse("site pages must not be requested as a user: " + pagesPath, pagesPath.startsWith("/users/"));

            final String contentPath = mock.takePath();
            assertTrue("page content must come from /sites/, got " + contentPath,
                    contentPath.startsWith("/sites/site-1/onenote/pages/page1/content"));
            assertFalse("site page content must not be requested as a user: " + contentPath, contentPath.startsWith("/users/"));

            // These two only confirm the section/page titles reached the result string, which
            // getSectionContents/getPageContents append before (and regardless of) extraction --
            // not that the HTML body above was extracted; see the class javadoc.
            assertTrue("section title must be included: " + content, content.contains("Section One"));
            assertTrue("page title must be included: " + content, content.contains("Page One"));
        }
    }

    /**
     * Same as the SITE full-chain test above, but for GROUP. Before this test, GROUP
     * coverage stopped at {@code getNotebookPage} (the listing call); sections, pages and
     * page content for groups had no coverage at all.
     */
    @Test
    public void test_getNotebookContent_groupScopeFullChainUsesGroupsPathThroughout() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            mock.enqueueJson("{\"value\":[{\"id\":\"sec1\",\"displayName\":\"Section One\"}]}");
            mock.enqueueJson("{\"value\":[{\"id\":\"page1\",\"title\":\"Page One\"}]}");
            // The body is never asserted on -- see the SITE version of this test for why
            // (extractorFactory is not wired into test_app.xml, so extraction never runs).
            mock.enqueueContent("text/html", "<html><body>UNASSERTED-EXTRACTION-NOT-EXERCISED</body></html>");
            mock.enqueueJson(NO_VALUES);
            client.client = mock.newGraphClient();

            final String content = client.getNotebookContent(NotebookScope.GROUP, "group-1", "nb1");

            assertEquals("sections, pages, page content and section groups must each be requested once", 4, mock.requestCount());

            final String sectionsPath = mock.takePath();
            assertTrue("sections must come from /groups/, got " + sectionsPath,
                    sectionsPath.startsWith("/groups/group-1/onenote/notebooks/nb1/sections"));

            final String pagesPath = mock.takePath();
            assertTrue("pages must come from /groups/, got " + pagesPath,
                    pagesPath.startsWith("/groups/group-1/onenote/sections/sec1/pages"));
            assertFalse("group pages must not be requested as a user: " + pagesPath, pagesPath.startsWith("/users/"));

            final String contentPath = mock.takePath();
            assertTrue("page content must come from /groups/, got " + contentPath,
                    contentPath.startsWith("/groups/group-1/onenote/pages/page1/content"));
            assertFalse("group page content must not be requested as a user: " + contentPath, contentPath.startsWith("/users/"));

            // These two only confirm the section/page titles reached the result string, which
            // getSectionContents/getPageContents append before (and regardless of) extraction --
            // not that the HTML body above was extracted; see the class javadoc.
            assertTrue("section title must be included: " + content, content.contains("Section One"));
            assertTrue("page title must be included: " + content, content.contains("Page One"));
        }
    }

    @Test
    public void test_getNotebookPage_requiresOwnerIdForSiteAndGroupScopes() throws Exception {
        try (Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            assertThrows(IllegalArgumentException.class, () -> client.getNotebookPage(NotebookScope.SITE, null));
            assertThrows(IllegalArgumentException.class, () -> client.getNotebookPage(NotebookScope.GROUP, null));
        }
    }

    /** A page which cannot be downloaded must not leave a notebook holding only its title. */
    @Test
    public void test_getNotebookContent_failedDownloadIsThrown() throws Exception {
        final String sections = "{\"value\":[{\"id\":\"sec1\",\"displayName\":\"Section One\"}]}";
        final String pages = "{\"value\":[{\"id\":\"page1\",\"title\":\"Page One\"}]}";
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();

            mock.enqueueJson(sections);
            mock.enqueueJson(pages);
            mock.enqueueStatus(500, null);
            assertThrows(ContentDownloadException.class, () -> client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1"));

            mock.enqueueJson(sections);
            mock.enqueueStatus(500, null);
            assertThrows(ContentDownloadException.class, () -> client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1"));

            // a page which is gone is left out, as before
            mock.enqueueJson(sections);
            mock.enqueueJson(pages);
            mock.enqueueStatus(404, null);
            mock.enqueueJson(NO_VALUES);
            assertTrue("the title of the page is kept",
                    client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1").contains("Page One"));
        }
    }

    /** Sections may sit in section groups, which nest and whose listings are paged. */
    @Test
    public void test_getNotebookContent_readsNestedSectionGroupsInEveryScope() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();
            for (final NotebookScope scope : NotebookScope.values()) {
                final String root = "/" + scope.name().toLowerCase(Locale.ROOT) + "s/owner-1/onenote";
                // the notebook: one section, and two pages of section groups
                mock.enqueueJson(values("sec1", "Top Section"));
                mock.enqueueJson(NO_VALUES);
                mock.enqueueJson(values("g1", "Group One", mock.url("/next-groups")));
                mock.enqueueJson(values("g3", "Group Three"));
                // g1: two pages of sections, read in reverse order, and one nested group
                mock.enqueueJson(values("sec2", "Grouped Section", mock.url("/next-sections")));
                mock.enqueueJson(values("sec3", "Second Grouped Section"));
                mock.enqueueJson(NO_VALUES);
                mock.enqueueJson(NO_VALUES);
                mock.enqueueJson(values("g2", "Group Two", mock.url("/next-child-groups")));
                mock.enqueueJson(NO_VALUES);
                // g2
                mock.enqueueJson(values("sec4", "Nested Section"));
                mock.enqueueJson(values("page4", "Nested Page"));
                mock.enqueueContent("text/html", "<html></html>");
                mock.enqueueJson(NO_VALUES);
                // g3
                mock.enqueueJson(NO_VALUES);
                mock.enqueueJson(NO_VALUES);

                final int before = mock.requestCount();
                final String content = client.getNotebookContent(scope, "owner-1", "nb1");

                for (final String text : new String[] { "Top Section", "Group One", "Grouped Section", "Second Grouped Section",
                        "Group Two", "Nested Section", "Nested Page", "Group Three" }) {
                    assertTrue(text + " is missing from " + content, content.contains(text));
                }
                assertEquals("", 16, mock.requestCount() - before);
                for (final String path : new String[] { "/notebooks/nb1/sections", "/sections/sec1/pages", "/notebooks/nb1/sectionGroups",
                        "/next-groups", "/sectionGroups/g1/sections", "/next-sections", "/sections/sec3/pages", "/sections/sec2/pages",
                        "/sectionGroups/g1/sectionGroups", "/next-child-groups", "/sectionGroups/g2/sections", "/sections/sec4/pages",
                        "/pages/page4/content", "/sectionGroups/g2/sectionGroups", "/sectionGroups/g3/sections",
                        "/sectionGroups/g3/sectionGroups" }) {
                    final String actual = mock.takePath();
                    final String expected = path.startsWith("/next") ? path : root + path;
                    assertTrue("expected " + expected + ", got " + actual, actual.startsWith(expected));
                }
            }
        }
    }

    @Test
    public void test_getNotebookContent_signedInUserSectionGroups() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();
            mock.enqueueJson(NO_VALUES);
            mock.enqueueJson(values("g1", "Group One"));
            mock.enqueueJson(NO_VALUES);
            mock.enqueueJson(NO_VALUES);

            client.getNotebookContent(NotebookScope.USER, null, "nb1");

            mock.takePath();
            for (final String path : new String[] { "/notebooks/nb1/sectionGroups", "/sectionGroups/g1/sections",
                    "/sectionGroups/g1/sectionGroups" }) {
                final String actual = mock.takePath();
                assertTrue("got " + actual, actual.startsWith("/me/onenote" + path));
            }
        }
    }

    /** A section group listing which cannot be read must not leave a partial notebook. */
    @Test
    public void test_getNotebookContent_failedSectionGroupListingIsThrown() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();
            final String group = values("g1", "Group One");
            final String firstPage = values("g1", "Group One", mock.url("/next-groups"));
            // the responses before the failure: the notebook's groups, their next page, a group's sections and groups
            final String[][] before = { {}, { firstPage }, { group }, { group, NO_VALUES } };
            for (final String[] responses : before) {
                for (final int status : new int[] { 500, 403 }) {
                    mock.enqueueJson(NO_VALUES);
                    for (final String response : responses) {
                        mock.enqueueJson(response);
                    }
                    mock.enqueueStatus(status, null);
                    // a failure after the first page does not mean the listing is gone or not shared
                    final boolean laterPage = responses.length == 1 && firstPage.equals(responses[0]);
                    final Class<? extends RuntimeException> expected =
                            status == 500 || laterPage ? ContentDownloadException.class : ApiException.class;
                    assertThrows(expected, () -> client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1"));
                }
            }
        }
    }

    /** A listing which fails after its first page is read again by a later crawl, so the old document is kept. */
    @Test
    public void test_getNotebookContent_failedLaterPageIsAFailedDownload() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();
            final String sections = values("sec1", "Section One", mock.url("/next-sections"));
            final String pages = values("page1", "Page One", mock.url("/next-pages"));
            // the responses before the failure: the next page of sections, then the next page of pages
            final String[][] before = { { sections }, { values("sec1", "Section One"), pages } };
            for (final String[] responses : before) {
                for (final int status : new int[] { 403, 404 }) {
                    for (final String response : responses) {
                        mock.enqueueJson(response);
                    }
                    mock.enqueueStatus(status, null);
                    assertThrows(ContentDownloadException.class, () -> client.getNotebookContent(NotebookScope.SITE, "site-1", "nb1"));
                }
            }
        }
    }

    private static String values(final String id, final String name) {
        return values(id, name, null);
    }

    private static String values(final String id, final String name, final String nextLink) {
        return "{\"value\":[{\"id\":\"" + id + "\",\"displayName\":\"" + name + "\",\"title\":\"" + name + "\"}]"
                + (nextLink == null ? "" : ",\"@odata.nextLink\":\"" + nextLink + "\"") + "}";
    }

    @Test
    public void test_getAttachmentContent_failedDownloadIsThrown() throws Exception {
        final ChatMessageAttachment attachment = new ChatMessageAttachment();
        attachment.setName("file.txt");
        attachment.setContentUrl("https://example.sharepoint.com/file.txt");
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();

            for (final int status : new int[] { 401, 500 }) {
                mock.enqueueStatus(status, null);
                assertThrows(ContentDownloadException.class, () -> client.getAttachmentContent(attachment));
            }
            mock.enqueueBrokenContent("content which is cut off in the middle of the body");
            assertThrows(ContentDownloadException.class, () -> client.getAttachmentContent(attachment));

            // a deleted or unshared file: the message is indexed without its text, as before
            for (final int status : new int[] { 400, 403, 404 }) {
                mock.enqueueStatus(status, null);
                assertEquals("", "", client.getAttachmentContent(attachment));
            }
        }
    }

    @Test
    public void test_getNotebookPageByNextLink_requestsTheGivenUrlInEveryScope() throws Exception {
        try (GraphMockServer mock = new GraphMockServer(); Microsoft365Client client = new Microsoft365Client(dummyParams())) {
            client.client = mock.newGraphClient();
            for (final NotebookScope scope : NotebookScope.values()) {
                mock.enqueueJson(NOTEBOOKS_JSON);

                client.getNotebookPageByNextLink(scope, "owner-1", mock.url("/next?$skiptoken=" + scope));

                assertEquals("", "/next?$skiptoken=" + scope, mock.takePath());
            }
        }
    }
}
