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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.ms365.client.GraphMockServer;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;

import com.microsoft.graph.models.FieldValueSet;
import com.microsoft.graph.models.List;
import com.microsoft.graph.models.ListInfo;
import com.microsoft.graph.models.ListItem;
import com.microsoft.graph.models.Site;
import com.microsoft.graph.serviceclient.GraphServiceClient;
import com.microsoft.kiota.serialization.JsonParseNodeFactory;

public class SharePointListDataStoreTest extends UnitDsTestCase {

    private static final Logger logger = LogManager.getLogger(SharePointListDataStoreTest.class);

    // for test
    public static final String tenant = "";
    public static final String clientId = "";
    public static final String clientSecret = "";

    private SharePointListDataStore dataStore;

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        dataStore = new SharePointListDataStore();
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        dataStore = null;
        super.tearDown(testInfo);
    }

    @Test
    public void test_getName() {
        assertEquals("SharePointListDataStore", dataStore.getName());
    }

    @Test
    public void test_getSiteId() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("site_id", "test-site-id");

        final String siteId = dataStore.getSiteId(paramMap);
        assertEquals("test-site-id", siteId);
    }

    @Test
    public void test_getListId() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_id", "test-list-id");

        final String listId = dataStore.getListId(paramMap);
        assertEquals("test-list-id", listId);
    }

    @Test
    public void test_isExcludedList() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("exclude_list_id", "list1,list2,list3");

        final List list1 = new List();
        list1.setId("list1");
        list1.setDisplayName("List 1");

        final List list2 = new List();
        list2.setId("list4");
        list2.setDisplayName("List 4");

        assertTrue(dataStore.isExcludedList(paramMap, list1));
        assertFalse(dataStore.isExcludedList(paramMap, list2));
    }

    @Test
    public void test_isSystemList() {
        final List list1 = new List();
        list1.setDisplayName("My Custom List");

        final List list2 = new List();
        list2.setDisplayName("Master Page Gallery");

        final List list3 = new List();
        list3.setDisplayName("Style Library");

        final List list4 = new List();
        list4.setDisplayName("User Information List");

        final List list5 = new List();
        list5.setDisplayName("_catalogs/masterpage");

        assertFalse(dataStore.isSystemList(list1));
        assertTrue(dataStore.isSystemList(list2));
        assertTrue(dataStore.isSystemList(list3));
        assertTrue(dataStore.isSystemList(list4));
        assertTrue(dataStore.isSystemList(list5));
    }

    @Test
    public void test_isSystemList_withSystemFacet() {
        // Test system list detection using Microsoft Graph API system facet
        // According to https://learn.microsoft.com/en-us/graph/api/resources/systemfacet?view=graph-rest-1.0

        // Create list with system facet
        final com.microsoft.graph.models.List systemListWithFacet = new com.microsoft.graph.models.List();
        systemListWithFacet.setDisplayName("User Information List");
        systemListWithFacet.setId("system-facet-list-id");
        // Simulate system facet presence
        systemListWithFacet.setSystem(new com.microsoft.graph.models.SystemFacet());

        // Create regular list without system facet
        final com.microsoft.graph.models.List regularList = new com.microsoft.graph.models.List();
        regularList.setDisplayName("Custom List");
        regularList.setId("regular-list-id");
        regularList.setSystem(null);

        // Create list that would be detected by name but has no system facet
        final com.microsoft.graph.models.List nameBasedSystemList = new com.microsoft.graph.models.List();
        nameBasedSystemList.setDisplayName("Master Page Gallery");
        nameBasedSystemList.setId("name-based-system-list-id");
        nameBasedSystemList.setSystem(null);

        // Test system facet detection takes priority
        assertTrue("List with system facet should be detected as system list", dataStore.isSystemList(systemListWithFacet));

        assertFalse("Regular list without system facet should not be detected as system list", dataStore.isSystemList(regularList));

        // Test fallback to name-based detection when no system facet
        assertTrue("Name-based system list should still be detected via fallback", dataStore.isSystemList(nameBasedSystemList));
    }

    @Test
    public void test_extractFieldValue() {
        final Map<String, Object> fields = new HashMap<>();
        fields.put("Title", "Test Title");
        fields.put("Description", "Test Description");
        fields.put("Notes", "Test Notes");
        fields.put("EmptyField", "");
        fields.put("NullField", null);

        // Test single field extraction
        assertEquals("Test Title", dataStore.extractFieldValue(fields, "Title"));
        assertEquals("Test Description", dataStore.extractFieldValue(fields, "Description"));

        // Test multiple field names (returns first non-empty)
        assertEquals("Test Title", dataStore.extractFieldValue(fields, "MissingField", "Title", "Description"));
        assertEquals("Test Description", dataStore.extractFieldValue(fields, "EmptyField", "NullField", "Description"));

        // Test with no matching fields
        assertNull(dataStore.extractFieldValue(fields, "MissingField", "AnotherMissing"));

        // Test with null fields map
        assertNull(dataStore.extractFieldValue(null, "Title"));

        // Test with empty field names
        assertNull(dataStore.extractFieldValue(fields));
    }

    @Test
    public void test_urlFilter() {
        // Test URL filter functionality added in processListItem improvement
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("include_pattern", ".*\\.xlsx?$");

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("exclude_pattern", ".*temp.*");

        final DataStoreParams paramMap3 = new DataStoreParams();
        // No URL filter patterns

        // Verify that URL filter parameters are correctly retrieved
        assertEquals("Should get include pattern", ".*\\.xlsx?$", paramMap1.getAsString("include_pattern"));
        assertEquals("Should get exclude pattern", ".*temp.*", paramMap2.getAsString("exclude_pattern"));
        assertNull("Should return null for no pattern", paramMap3.getAsString("include_pattern"));
    }

    @Test
    public void test_statsTracking_parameters() {
        // Test that statistical tracking parameters are correctly handled
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("site_id", "test-site-id");
        paramMap.put("list_id", "test-list-id");
        paramMap.put("number_of_threads", "2");

        // Verify parameters are accessible for stats tracking
        assertEquals("Should get site ID for stats", "test-site-id", paramMap.getAsString("site_id"));
        assertEquals("Should get list ID for stats", "test-list-id", paramMap.getAsString("list_id"));
        assertEquals("Should get thread count for stats", "2", paramMap.getAsString("number_of_threads"));
    }

    @Test
    public void test_failureHandling_parameters() {
        // Test that failure handling parameters are correctly configured
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("ignore_error", "true");

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("ignore_error", "false");

        final DataStoreParams paramMap3 = new DataStoreParams();
        // Default should be false

        assertTrue("Should parse ignore_error=true", dataStore.isIgnoreError(paramMap1));
        assertFalse("Should parse ignore_error=false", dataStore.isIgnoreError(paramMap2));
        assertFalse("Should default to false", dataStore.isIgnoreError(paramMap3));
    }

    @Test
    public void test_permissionProcessing_configuration() {
        // Test that permission-related configurations are properly handled
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("site_id", "test-site-123");

        // Test that parameters needed for permission processing are available
        assertEquals("Should get site ID for permission context", "test-site-123", paramMap.getAsString("site_id"));
    }

    @Test
    public void test_isIgnoreError() {
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("ignore_error", "true");

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("ignore_error", "false");

        final DataStoreParams paramMap3 = new DataStoreParams();

        assertTrue(dataStore.isIgnoreError(paramMap1));
        assertFalse(dataStore.isIgnoreError(paramMap2));
        assertFalse(dataStore.isIgnoreError(paramMap3)); // default is false
    }

    @Test
    public void test_isIgnoreSystemLists() {
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("ignore_system_lists", "true");

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("ignore_system_lists", "false");

        final DataStoreParams paramMap3 = new DataStoreParams();

        assertTrue(dataStore.isIgnoreSystemLists(paramMap1));
        assertFalse(dataStore.isIgnoreSystemLists(paramMap2));
        assertTrue(dataStore.isIgnoreSystemLists(paramMap3)); // default is true
    }

    @Test
    public void test_isIgnoreSystemLists_withSystemListFiltering() {
        // Test the logic used in storeData method for filtering system lists
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("ignore_system_lists", "true"); // Should exclude system lists

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("ignore_system_lists", "false"); // Should include system lists

        final List systemList = new List();
        systemList.setDisplayName("Master Page Gallery");
        systemList.setId("system-list-id");

        final List regularList = new List();
        regularList.setDisplayName("Custom List");
        regularList.setId("regular-list-id");

        // Test the filtering logic: (!isIgnoreSystemLists(paramMap) || !isSystemList(list))
        // When ignore_system_lists=true and list is system -> false (should be excluded)
        assertFalse("System list should be excluded when ignore_system_lists=true",
                (!dataStore.isIgnoreSystemLists(paramMap1) || !dataStore.isSystemList(systemList)));

        // When ignore_system_lists=true and list is regular -> true (should be included)
        assertTrue("Regular list should be included when ignore_system_lists=true",
                (!dataStore.isIgnoreSystemLists(paramMap1) || !dataStore.isSystemList(regularList)));

        // When ignore_system_lists=false and list is system -> true (should be included)
        assertTrue("System list should be included when ignore_system_lists=false",
                (!dataStore.isIgnoreSystemLists(paramMap2) || !dataStore.isSystemList(systemList)));

        // When ignore_system_lists=false and list is regular -> true (should be included)
        assertTrue("Regular list should be included when ignore_system_lists=false",
                (!dataStore.isIgnoreSystemLists(paramMap2) || !dataStore.isSystemList(regularList)));
    }

    @Test
    public void test_threadPoolCreation() {
        // Test that number_of_threads parameter is correctly parsed
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("number_of_threads", "1");

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("number_of_threads", "3");

        final DataStoreParams paramMap3 = new DataStoreParams();
        // No number_of_threads parameter - should default to 1

        // Verify parameter parsing
        assertEquals("Should parse number_of_threads=1", "1", paramMap1.getAsString("number_of_threads", "1"));
        assertEquals("Should parse number_of_threads=3", "3", paramMap2.getAsString("number_of_threads", "1"));
        assertEquals("Should default to 1 when not specified", "1", paramMap3.getAsString("number_of_threads", "1"));

        // Test that the parameter gets parsed as an integer without exceptions
        try {
            Integer.parseInt(paramMap1.getAsString("number_of_threads", "1"));
            Integer.parseInt(paramMap2.getAsString("number_of_threads", "1"));
            Integer.parseInt(paramMap3.getAsString("number_of_threads", "1"));
        } catch (NumberFormatException e) {
            fail("Should be able to parse number_of_threads as integer");
        }
    }

    @Test
    public void test_isExcludedList_multipleLists() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("exclude_list_id", "list1,list2, list3 ");

        final List excludedList1 = new List();
        excludedList1.setId("list1");
        excludedList1.setDisplayName("Excluded List 1");

        final List excludedList2 = new List();
        excludedList2.setId("list2");
        excludedList2.setDisplayName("Excluded List 2");

        final List excludedList3 = new List();
        excludedList3.setId("list3");
        excludedList3.setDisplayName("Excluded List 3");

        final List allowedList = new List();
        allowedList.setId("list4");
        allowedList.setDisplayName("Allowed List");

        assertTrue("List 1 should be excluded", dataStore.isExcludedList(paramMap, excludedList1));
        assertTrue("List 2 should be excluded", dataStore.isExcludedList(paramMap, excludedList2));
        assertTrue("List 3 should be excluded", dataStore.isExcludedList(paramMap, excludedList3));
        assertFalse("List 4 should not be excluded", dataStore.isExcludedList(paramMap, allowedList));
    }

    @Test
    public void test_isExcludedList_emptyExcludeList() {
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("exclude_list_id", "");

        final DataStoreParams paramMap2 = new DataStoreParams();
        // No exclude_list_id parameter set

        final List list = new List();
        list.setId("any-list-id");
        list.setDisplayName("Any List");

        assertFalse("List should not be excluded with empty exclude list", dataStore.isExcludedList(paramMap1, list));
        assertFalse("List should not be excluded with no exclude parameter", dataStore.isExcludedList(paramMap2, list));
    }

    @Test
    public void test_numberOfThreads_threadPoolManagement() {
        // Test thread pool creation and management with different thread counts
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("number_of_threads", "1");

        final DataStoreParams paramMap3 = new DataStoreParams();
        paramMap3.put("number_of_threads", "3");

        final DataStoreParams paramMap5 = new DataStoreParams();
        paramMap5.put("number_of_threads", "5");

        // Test parameter parsing and validation
        assertEquals("Should correctly parse 1 thread", 1, Integer.parseInt(paramMap1.getAsString("number_of_threads", "1")));
        assertEquals("Should correctly parse 3 threads", 3, Integer.parseInt(paramMap3.getAsString("number_of_threads", "1")));
        assertEquals("Should correctly parse 5 threads", 5, Integer.parseInt(paramMap5.getAsString("number_of_threads", "1")));

        // Test that we can create ExecutorServices with the parsed values without issues
        try {
            final ExecutorService executor1 =
                    java.util.concurrent.Executors.newFixedThreadPool(Integer.parseInt(paramMap1.getAsString("number_of_threads", "1")));
            final ExecutorService executor3 =
                    java.util.concurrent.Executors.newFixedThreadPool(Integer.parseInt(paramMap3.getAsString("number_of_threads", "1")));
            final ExecutorService executor5 =
                    java.util.concurrent.Executors.newFixedThreadPool(Integer.parseInt(paramMap5.getAsString("number_of_threads", "1")));

            // Clean up executors
            executor1.shutdown();
            executor3.shutdown();
            executor5.shutdown();
        } catch (Exception e) {
            fail("Should be able to create thread pools with parsed thread counts: " + e.getMessage());
        }
    }

    @Test
    public void test_numberOfThreads_listProcessingFutures() {
        // Test that list processing properly manages futures for concurrent execution
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("number_of_threads", "2");
        paramMap.put("site_id", "test-site");

        // Test that the thread count parameter is correctly used
        assertEquals("Should parse thread count correctly", "2", paramMap.getAsString("number_of_threads", "1"));

        // Verify that ExecutorService can be created with the specified thread count
        try {
            final ExecutorService executor =
                    java.util.concurrent.Executors.newFixedThreadPool(Integer.parseInt(paramMap.getAsString("number_of_threads", "1")));

            // Test that we can submit tasks to the executor
            final java.util.List<java.util.concurrent.Future<?>> futures = new java.util.concurrent.CopyOnWriteArrayList<>();

            // Submit some test tasks
            for (int i = 0; i < 3; i++) {
                final int taskId = i;
                futures.add(executor.submit(() -> {
                    // Simulate some work
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return taskId;
                }));
            }

            // Wait for all tasks to complete
            for (final java.util.concurrent.Future<?> future : futures) {
                future.get(); // This will block until the task completes
            }

            executor.shutdown();
            assertTrue("Executor should shut down successfully", executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        } catch (Exception e) {
            fail("Should be able to manage futures with thread pool: " + e.getMessage());
        }
    }

    @Test
    public void test_ignoreSystemLists_specificListId() {
        // Test that ignore_system_lists is respected even when a specific list_id is provided
        final DataStoreParams paramMap1 = new DataStoreParams();
        paramMap1.put("ignore_system_lists", "true");
        paramMap1.put("site_id", "test-site-id");
        paramMap1.put("list_id", "system-list-id");

        final DataStoreParams paramMap2 = new DataStoreParams();
        paramMap2.put("ignore_system_lists", "false");
        paramMap2.put("site_id", "test-site-id");
        paramMap2.put("list_id", "system-list-id");

        // Test that we can identify system lists correctly
        final com.microsoft.graph.models.List systemList = new com.microsoft.graph.models.List();
        systemList.setId("system-list-id");
        systemList.setDisplayName("Master Page Gallery");

        final com.microsoft.graph.models.List regularList = new com.microsoft.graph.models.List();
        regularList.setId("regular-list-id");
        regularList.setDisplayName("Custom List");

        // Test the ignore_system_lists logic
        assertTrue("Should ignore system lists when ignore_system_lists=true", dataStore.isIgnoreSystemLists(paramMap1));
        assertFalse("Should not ignore system lists when ignore_system_lists=false", dataStore.isIgnoreSystemLists(paramMap2));

        // Test system list detection
        assertTrue("Should detect system list correctly", dataStore.isSystemList(systemList));
        assertFalse("Should not detect regular list as system", dataStore.isSystemList(regularList));

        // Test the logic used in storeData for specific list ID: (!isIgnoreSystemLists(paramMap) || !isSystemList(list))
        assertFalse("System list should be skipped when ignore_system_lists=true",
                (!dataStore.isIgnoreSystemLists(paramMap1) || !dataStore.isSystemList(systemList)));

        assertTrue("System list should be processed when ignore_system_lists=false",
                (!dataStore.isIgnoreSystemLists(paramMap2) || !dataStore.isSystemList(systemList)));

        assertTrue("Regular list should always be processed regardless of ignore_system_lists setting",
                (!dataStore.isIgnoreSystemLists(paramMap1) || !dataStore.isSystemList(regularList)));
    }

    @Test
    public void test_ignoreSystemLists_defaultBehavior() {
        // Test default behavior when ignore_system_lists is not specified
        final DataStoreParams paramMapDefault = new DataStoreParams();
        paramMapDefault.put("site_id", "test-site-id");

        // Default should be true (ignore system lists)
        assertTrue("Default behavior should ignore system lists", dataStore.isIgnoreSystemLists(paramMapDefault));

        // Test various system list names
        final com.microsoft.graph.models.List[] systemLists =
                { createList("master-page-id", "Master Page Gallery"), createList("style-lib-id", "Style Library"),
                        createList("catalogs-id", "_catalogs/masterpage"), createList("workflow-id", "Workflow Tasks"),
                        createList("user-info-id", "User Information List"), createList("access-req-id", "Access Requests"),
                        createList("form-templates-id", "Form Templates"), createList("underscore-id", "_Hidden List") };

        for (final com.microsoft.graph.models.List systemList : systemLists) {
            assertTrue("Should detect '" + systemList.getDisplayName() + "' as system list", dataStore.isSystemList(systemList));

            // Test that system lists would be skipped with default settings
            assertFalse("System list '" + systemList.getDisplayName() + "' should be skipped with default settings",
                    (!dataStore.isIgnoreSystemLists(paramMapDefault) || !dataStore.isSystemList(systemList)));
        }
    }

    @Test
    public void test_ignoreSystemLists_edgeCases() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("ignore_system_lists", "true");

        // Test with null display name
        final com.microsoft.graph.models.List nullNameList = new com.microsoft.graph.models.List();
        nullNameList.setId("null-name-id");
        nullNameList.setDisplayName(null);

        // Test with empty display name
        final com.microsoft.graph.models.List emptyNameList = new com.microsoft.graph.models.List();
        emptyNameList.setId("empty-name-id");
        emptyNameList.setDisplayName("");

        // Test with case variations
        final com.microsoft.graph.models.List upperCaseList = new com.microsoft.graph.models.List();
        upperCaseList.setId("upper-case-id");
        upperCaseList.setDisplayName("MASTER PAGE GALLERY");

        final com.microsoft.graph.models.List mixedCaseList = new com.microsoft.graph.models.List();
        mixedCaseList.setId("mixed-case-id");
        mixedCaseList.setDisplayName("Style Library");

        // Null and empty names should not be considered system lists
        assertFalse("List with null display name should not be system list", dataStore.isSystemList(nullNameList));
        assertFalse("List with empty display name should not be system list", dataStore.isSystemList(emptyNameList));

        // Case variations should still be detected as system lists
        assertTrue("Upper case system list should be detected", dataStore.isSystemList(upperCaseList));
        assertTrue("Mixed case system list should be detected", dataStore.isSystemList(mixedCaseList));
    }

    private com.microsoft.graph.models.List createList(final String id, final String displayName) {
        final com.microsoft.graph.models.List list = new com.microsoft.graph.models.List();
        list.setId(id);
        list.setDisplayName(displayName);
        return list;
    }

    @Test
    public void testStoreData() {
        // This test requires actual Microsoft 365 credentials and would be integration test
        // Uncomment and provide credentials for actual testing

        /*
        if (tenant.isEmpty() || clientId.isEmpty() || clientSecret.isEmpty()) {
            logger.info("Skip testStoreData because credentials are not set.");
            return;
        }

        final Map<String, String> scriptMap = new HashMap<>();
        final Map<String, Object> defaultDataMap = new HashMap<>();

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("tenant", tenant);
        paramMap.put("client_id", clientId);
        paramMap.put("client_secret", clientSecret);
        paramMap.put("number_of_threads", "1");
        paramMap.put("ignore_error", "true");
        paramMap.put("site_id", "root"); // Test with root site

        final TestCallback callback = new TestCallback();

        dataStore.storeData(null, callback, paramMap, scriptMap, defaultDataMap);

        logger.info("Callback count: {}", callback.getCount());
        assertTrue(callback.getCount() > 0);
        */
    }

    @Test
    public void test_isTargetListType_acceptsNumericTemplateIds() {
        // The README tells users to write list_template_filter=100,101. Graph returns the
        // template as a name, so those settings used to match nothing and the crawl produced
        // no items at all.
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "100,101");

        assertTrue("100 must select genericList", dataStore.isTargetListType(paramMap, listWithTemplate("genericList")));
        assertTrue("101 must select documentLibrary", dataStore.isTargetListType(paramMap, listWithTemplate("documentLibrary")));
        assertFalse("a template outside the filter must be rejected", dataStore.isTargetListType(paramMap, listWithTemplate("survey")));
    }

    @Test
    public void test_isTargetListType_acceptsEventsTasksDiscussionPictureIds() {
        // Template names Graph reported for these lists on a SharePoint Online tenant. A Tasks
        // list created there is 171 (tasksWithTimelineAndHierarchy), not the legacy 107.
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "106,108,109,171");

        assertTrue("106 must select events", dataStore.isTargetListType(paramMap, listWithTemplate("events")));
        assertTrue("108 must select discussionBoard", dataStore.isTargetListType(paramMap, listWithTemplate("discussionBoard")));
        assertTrue("109 must select pictureLibrary", dataStore.isTargetListType(paramMap, listWithTemplate("pictureLibrary")));
        assertTrue("171 must select tasksWithTimelineAndHierarchy",
                dataStore.isTargetListType(paramMap, listWithTemplate("tasksWithTimelineAndHierarchy")));
        assertFalse(dataStore.isTargetListType(paramMap, listWithTemplate("genericList")));
    }

    @Test
    public void test_isTargetListType_stillAcceptsTemplateNames() {
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "genericList,documentLibrary");

        assertTrue(dataStore.isTargetListType(paramMap, listWithTemplate("genericList")));
        assertTrue(dataStore.isTargetListType(paramMap, listWithTemplate("documentLibrary")));
        assertFalse(dataStore.isTargetListType(paramMap, listWithTemplate("survey")));
    }

    @Test
    public void test_isTargetListType_mixedNumericAndNameIsAccepted() {
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "100,documentLibrary");

        assertTrue(dataStore.isTargetListType(paramMap, listWithTemplate("genericList")));
        assertTrue(dataStore.isTargetListType(paramMap, listWithTemplate("documentLibrary")));
    }

    @Test
    public void test_isTargetListType_blankFilterAcceptsEverything() {
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();

        assertTrue(dataStore.isTargetListType(paramMap, listWithTemplate("survey")));
    }

    @Test
    public void test_isProcessableListItemType_defaultsToGenericListOnly() {
        // Unchanged default: without an explicit filter, only generic lists are processed.
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();

        assertTrue(dataStore.isProcessableListItemType(paramMap, "genericList"));
        assertFalse(dataStore.isProcessableListItemType(paramMap, "documentLibrary"));
    }

    @Test
    public void test_isProcessableListItemType_honoursExplicitFilter() {
        // Setting the filter used to be pointless: processListItem dropped anything that was
        // not a generic list regardless.
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "101");

        assertTrue(dataStore.isProcessableListItemType(paramMap, "documentLibrary"));
        assertFalse(dataStore.isProcessableListItemType(paramMap, "genericList"));
    }

    @Test
    public void test_unknownListTemplateFilterTokenWarnsOnceNotPerItem() {
        // list_template_filter=107,100 against a genericList: "107" has no documented mapping,
        // so evaluating it used to warn - and c01b81f made isTargetListType run once per list
        // item via isProcessableListItemType, so that warning used to repeat once per item.
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "107,100");

        final AtomicInteger warnCount = new AtomicInteger();
        final org.apache.logging.log4j.core.Logger coreLogger =
                (org.apache.logging.log4j.core.Logger) LogManager.getLogger(SharePointListDataStore.class);
        final AbstractAppender appender =
                new AbstractAppender("test-unknown-template-warn-counter", null, null, false, Property.EMPTY_ARRAY) {
                    @Override
                    public void append(final LogEvent event) {
                        if (event.getLevel() == Level.WARN
                                && event.getMessage().getFormattedMessage().contains("Unknown list template ID")) {
                            warnCount.incrementAndGet();
                        }
                    }
                };
        appender.start();
        coreLogger.addAppender(appender);
        try {
            // storeData calls this exactly once per crawl, regardless of how many lists or
            // items it goes on to process.
            dataStore.validateListTemplateFilter(paramMap);
            assertEquals("the unmapped numeric token must warn exactly once", 1, warnCount.get());

            // Simulate processListItem calling isProcessableListItemType once per item, as it
            // does for every item in a matching list (c01b81f).
            for (int i = 0; i < 25; i++) {
                assertTrue(dataStore.isProcessableListItemType(paramMap, "genericList"));
            }
            assertEquals("evaluating the filter for 25 items must not add further warnings", 1, warnCount.get());
        } finally {
            coreLogger.removeAppender(appender);
            appender.stop();
        }
    }

    @Test
    public void test_blankListTemplateFilterTokenDoesNotWarn() {
        // list_template_filter=100,,101 - the blank entry used to be reported as an "unknown
        // numeric ID" because "".chars().allMatch(Character::isDigit) is vacuously true for an
        // empty stream.
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "100,,101");

        final AtomicInteger warnCount = new AtomicInteger();
        final org.apache.logging.log4j.core.Logger coreLogger =
                (org.apache.logging.log4j.core.Logger) LogManager.getLogger(SharePointListDataStore.class);
        final AbstractAppender appender =
                new AbstractAppender("test-blank-template-warn-counter", null, null, false, Property.EMPTY_ARRAY) {
                    @Override
                    public void append(final LogEvent event) {
                        if (event.getLevel() == Level.WARN
                                && event.getMessage().getFormattedMessage().contains("Unknown list template ID")) {
                            warnCount.incrementAndGet();
                        }
                    }
                };
        appender.start();
        coreLogger.addAppender(appender);
        try {
            dataStore.validateListTemplateFilter(paramMap);
            assertEquals("a blank token must be silently ignored, not treated as an unknown numeric ID", 0, warnCount.get());

            // The match outcome itself must be unaffected by the blank token.
            assertTrue(dataStore.isTargetListType(paramMap, listWithTemplate("documentLibrary")));
            assertFalse(dataStore.isTargetListType(paramMap, listWithTemplate("survey")));
            assertEquals("evaluating the blank token via isTargetListType must not warn either", 0, warnCount.get());
        } finally {
            coreLogger.removeAppender(appender);
            appender.stop();
        }
    }

    /**
     * List items must not touch {@code GET /sites/{id}/permissions}: it needs
     * {@code Sites.FullControl.All} and returns only application grants, never user or group
     * roles. Runs {@link SharePointListDataStore#processListItem} -- the method that used to call
     * it once per item -- against a real {@link Microsoft365Client} wired to a
     * {@link GraphMockServer}, so the assertion is on actual HTTP traffic, not a mock's
     * bookkeeping. The item's fields are pre-populated so the (unrelated) field-refresh branch
     * makes no request of its own, leaving the permissions call as the only possible traffic.
     *
     * <p>After this branch, {@code default_permissions} is the item's <em>only</em> role source
     * (see the removed {@code getSitePermissions} call above), so this also asserts the roles the
     * item is actually indexed with -- exactly {@code PermissionHelper#encode}'s output for each
     * configured entry, nothing more. Deleting the {@code default_permissions} block from
     * {@link SharePointListDataStore#processListItem} leaves this list findable by nobody while
     * the earlier assertions above stay green, so without this it is uncovered.
     */
    @Test
    public void test_processListItem_doesNotRequestSitePermissions() throws Exception {
        // crawlerStatsHelper and permissionHelper are not wired into test_app.xml, and both in
        // turn need systemHelper (also not wired) -- crawlerStatsHelper directly, permissionHelper
        // via its @Resource field, which plain ComponentUtil.register(...) does not auto-inject
        // (see TestablePermissionHelper below) -- so all three are registered directly here, the
        // same pattern Microsoft365DataStorePermissionTest and OneNoteDataStoreTest use.
        final org.codelibs.fess.helper.SystemHelper systemHelper = new org.codelibs.fess.helper.SystemHelper();
        ComponentUtil.register(systemHelper, "systemHelper");
        final org.codelibs.fess.helper.CrawlerStatsHelper crawlerStatsHelper = new org.codelibs.fess.helper.CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        final TestablePermissionHelper permissionHelper = new TestablePermissionHelper();
        permissionHelper.useSystemHelper(systemHelper);
        ComponentUtil.register(permissionHelper, "permissionHelper");

        final String roleField = ComponentUtil.getFessConfig().getIndexFieldRole();
        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put(roleField, "item.roles");

        // convertValue's real path goes through ComponentUtil.getScriptEngineFactory(), which
        // this unit test has no business standing up -- see OneNoteDataStoreTest's identical seam.
        // "item.roles" is the only template used here, so it is resolved with a direct nested map
        // lookup instead; processListItem itself, including the roles-assembly logic under test,
        // is exercised completely unmodified.
        final SharePointListDataStore roleAwareDataStore = new SharePointListDataStore() {
            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                if ("item.roles".equals(template) && resultMap.get(LIST_ITEM) instanceof final Map<?, ?> itemMap) {
                    return itemMap.get(LIST_ITEM_ROLES);
                }
                return super.convertValue(scriptType, template, resultMap);
            }
        };

        try (GraphMockServer server = new GraphMockServer();
                MockableMicrosoft365Client client = new MockableMicrosoft365Client(dummyParams())) {
            // Queued defensively, not consumed by the fixed code: if a regression reintroduces a
            // site-permissions request, this lets it complete (with an empty result) instead of
            // blocking the test on an unfulfilled mock response, so the /permissions assertion
            // below is what fails, quickly and legibly.
            server.enqueueJson("{\"value\":[]}");
            client.useServer(server.newGraphClient());

            final Site site = new Site();
            site.setId("site-1");
            site.setDisplayName("Site");
            site.setWebUrl("https://example.sharepoint.com/sites/site-1");

            final ListInfo info = new ListInfo();
            info.setTemplate("genericList");
            final List list = new List();
            list.setId("list-1");
            list.setDisplayName("List");
            list.setWebUrl("https://example.sharepoint.com/sites/site-1/Lists/List");
            list.setList(info);

            final ListItem item = new ListItem();
            item.setId("item-1");
            item.setWebUrl("https://example.sharepoint.com/sites/site-1/Lists/List/DispForm.aspx?ID=1");
            final FieldValueSet fields = new FieldValueSet();
            final Map<String, Object> additionalData = new HashMap<>();
            additionalData.put("Title", "Test Item");
            fields.setAdditionalData(additionalData);
            item.setFields(fields);

            final Map<String, Object> configMap = new LinkedHashMap<>();
            configMap.put(SharePointListDataStore.IGNORE_ERROR, Boolean.FALSE);

            final DataStoreParams paramMap = new DataStoreParams();
            paramMap.put(SharePointListDataStore.DEFAULT_PERMISSIONS, "{role}admin,{group}sales");

            final TestCallback callback = new TestCallback();
            roleAwareDataStore.processListItem(new DataConfig(), callback, configMap, paramMap, scriptMap, new HashMap<>(), client, site,
                    list, item, java.util.List.of());

            assertEquals("processListItem must index the item despite there being no site-permission source", 1, callback.getCount());

            final java.util.List<String> paths = new ArrayList<>();
            for (int i = 0; i < server.requestCount(); i++) {
                paths.add(server.takePath());
            }
            assertFalse("no request may end in /permissions, but got: " + paths,
                    paths.stream().anyMatch(path -> path.contains("/permissions")));

            @SuppressWarnings("unchecked")
            final java.util.List<String> roles = (java.util.List<String>) callback.getLastDataMap().get(roleField);
            final java.util.Set<String> expectedRoles = new java.util.HashSet<>(
                    java.util.List.of(permissionHelper.encode("{role}admin"), permissionHelper.encode("{group}sales")));
            assertEquals(
                    "default_permissions is the item's only role source, so the indexed roles must be exactly its encoded entries, got "
                            + roles,
                    expectedRoles, roles == null ? java.util.Set.of() : new java.util.HashSet<>(roles));
        }
    }

    /**
     * {@code Microsoft365Client#getSiteLists} puts {@code system} in {@code $select}, which is what
     * makes Graph return system-managed lists at all, and hidden lists such as
     * {@code TaxonomyHiddenList} are returned too. Their URLs are ordinary {@code /Lists/...} paths
     * and their template is {@code genericList}, so only Graph's own flags - the {@code system}
     * facet and {@code list.hidden} - tell them apart. Runs {@code storeListBySite} on the
     * deserialized Graph response and records which lists reach {@code storeList}.
     */
    @Test
    public void test_storeListBySite_skipsHiddenAndSystemManagedLists() throws Exception {
        final String listsJson = "{\"value\":[" //
                + "{\"id\":\"list-1\",\"displayName\":\"TestGenericList\",\"system\":null,"
                + "\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/TestGenericList\","
                + "\"list\":{\"contentTypesEnabled\":false,\"hidden\":false,\"template\":\"genericList\"}}," //
                + "{\"id\":\"list-2\",\"displayName\":\"TaxonomyHiddenList\","
                + "\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/TaxonomyHiddenList\","
                + "\"list\":{\"contentTypesEnabled\":false,\"hidden\":true,\"template\":\"genericList\"}}," //
                + "{\"id\":\"list-3\",\"displayName\":\"SystemManagedList\",\"system\":{},"
                + "\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/SystemManagedList\","
                + "\"list\":{\"contentTypesEnabled\":false,\"hidden\":false,\"template\":\"genericList\"}}" //
                + "]}";
        final String siteJson = "{\"id\":\"site-1\",\"displayName\":\"Site\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1\"}";

        final java.util.List<String> defaultStored = new ArrayList<>();
        final java.util.List<String> allStored = new ArrayList<>();
        try (GraphMockServer server = new GraphMockServer();
                MockableMicrosoft365Client client = new MockableMicrosoft365Client(dummyParams())) {
            client.useServer(server.newGraphClient());

            server.enqueueJson(siteJson);
            server.enqueueJson(listsJson);
            recordingDataStore(defaultStored).storeListBySite(new DataConfig(), new TestCallback(), new DataStoreParams(), new HashMap<>(),
                    new HashMap<>(), new LinkedHashMap<>(), null, client, "site-1");

            final DataStoreParams includeSystem = new DataStoreParams();
            includeSystem.put("ignore_system_lists", "false");
            server.enqueueJson(siteJson);
            server.enqueueJson(listsJson);
            recordingDataStore(allStored).storeListBySite(new DataConfig(), new TestCallback(), includeSystem, new HashMap<>(),
                    new HashMap<>(), new LinkedHashMap<>(), null, client, "site-1");
        }

        assertEquals("hidden and system-managed lists must be skipped by default", java.util.List.of("TestGenericList"), defaultStored);
        assertEquals("ignore_system_lists=false must still crawl them",
                java.util.List.of("TestGenericList", "TaxonomyHiddenList", "SystemManagedList"), allStored);
    }

    private static SharePointListDataStore recordingDataStore(final java.util.List<String> stored) {
        return new SharePointListDataStore() {
            @Override
            protected void storeList(final DataConfig dataConfig, final IndexUpdateCallback callback, final Map<String, Object> configMap,
                    final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
                    final ExecutorService executorService, final Microsoft365Client client, final Site site, final List list) {
                stored.add(list.getDisplayName());
            }
        };
    }

    /** Credentials are never used: GraphMockServer does not authenticate, and ClientSecretCredential
     *  acquires tokens lazily, so construction is offline. */
    private static DataStoreParams dummyParams() {
        final DataStoreParams params = new DataStoreParams();
        params.put("tenant", "dummy-tenant");
        params.put("client_id", "dummy-client-id");
        params.put("client_secret", "dummy-client-secret");
        return params;
    }

    /**
     * {@link Microsoft365Client#client} is {@code protected}, reachable directly only from its
     * own {@code client} package (see {@code Microsoft365ClientMockTest}); this subclass exposes
     * it to tests in this package too, so a real {@code Microsoft365Client} can be pointed at a
     * {@link GraphMockServer} instead of stubbing individual methods with Mockito.
     */
    private static final class MockableMicrosoft365Client extends Microsoft365Client {
        MockableMicrosoft365Client(final DataStoreParams params) {
            super(params);
        }

        void useServer(final GraphServiceClient graphClient) {
            this.client = graphClient;
        }
    }

    /**
     * {@code PermissionHelper#systemHelper} is {@code @Resource}-injected, which plain
     * {@code ComponentUtil.register(...)} does not perform in this minimal test container; this
     * subclass sets it directly so {@code encode(...)} is safe to call.
     */
    /**
     * The data config's own Permissions field arrives in {@code defaultDataMap} under the role
     * index field, and {@code processListItem} folds it into the item's ACL on top of
     * {@code default_permissions}.
     *
     * <p>{@code test_processListItem_doesNotRequestSitePermissions} above passes an empty
     * {@code defaultDataMap}, so it pins the {@code default_permissions} half only; dropping the
     * fold left the configured roles off every list item with that test still green. Pins both
     * halves and their order.</p>
     */
    @Test
    public void test_processListItem_foldsDefaultDataMapRoleIntoItemRoles() {
        final org.codelibs.fess.helper.SystemHelper systemHelper = new org.codelibs.fess.helper.SystemHelper();
        ComponentUtil.register(systemHelper, "systemHelper");
        final org.codelibs.fess.helper.CrawlerStatsHelper crawlerStatsHelper = new org.codelibs.fess.helper.CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        final TestablePermissionHelper permissionHelper = new TestablePermissionHelper();
        permissionHelper.useSystemHelper(systemHelper);
        ComponentUtil.register(permissionHelper, "permissionHelper");

        final String roleField = ComponentUtil.getFessConfig().getIndexFieldRole();
        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put(roleField, "item.roles");

        // Same convertValue seam as test_processListItem_doesNotRequestSitePermissions above: the
        // real path goes through ComponentUtil.getScriptEngineFactory(), which this unit test has
        // no business standing up. processListItem itself runs unmodified.
        final SharePointListDataStore roleAwareDataStore = new SharePointListDataStore() {
            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                if ("item.roles".equals(template) && resultMap.get(LIST_ITEM) instanceof final Map<?, ?> itemMap) {
                    return itemMap.get(LIST_ITEM_ROLES);
                }
                return super.convertValue(scriptType, template, resultMap);
            }
        };

        final Site site = new Site();
        site.setId("site-1");
        site.setDisplayName("Site");
        site.setWebUrl("https://example.sharepoint.com/sites/site-1");

        final ListInfo info = new ListInfo();
        info.setTemplate("genericList");
        final List list = new List();
        list.setId("list-1");
        list.setDisplayName("List");
        list.setWebUrl("https://example.sharepoint.com/sites/site-1/Lists/List");
        list.setList(info);

        final ListItem item = new ListItem();
        item.setId("item-1");
        item.setWebUrl("https://example.sharepoint.com/sites/site-1/Lists/List/DispForm.aspx?ID=1");
        final FieldValueSet fields = new FieldValueSet();
        final Map<String, Object> additionalData = new HashMap<>();
        additionalData.put("Title", "Test Item");
        fields.setAdditionalData(additionalData);
        item.setFields(fields);

        final Map<String, Object> configMap = new LinkedHashMap<>();
        configMap.put(SharePointListDataStore.IGNORE_ERROR, Boolean.FALSE);

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put(SharePointListDataStore.DEFAULT_PERMISSIONS, "{role}admin");

        final Map<String, Object> defaultDataMap = new HashMap<>();
        defaultDataMap.put(roleField, java.util.List.of("1config-role"));

        final TestCallback callback = new TestCallback();
        // The client is only reached to refresh empty fields; this item already carries them, so
        // null is never dereferenced and no Graph transport is needed.
        roleAwareDataStore.processListItem(new DataConfig(), callback, configMap, paramMap, scriptMap, defaultDataMap, null, site, list,
                item, java.util.List.of());

        assertEquals("processListItem must have indexed the item exactly once", 1, callback.getCount());

        @SuppressWarnings("unchecked")
        final java.util.List<String> roles = (java.util.List<String>) callback.getLastDataMap().get(roleField);
        assertEquals("the item's ACL must hold default_permissions first, then the data config's own roles",
                java.util.List.of(permissionHelper.encode("{role}admin"), "1config-role"), roles);
    }

    /**
     * A library keeps its display form under {@code Forms/}; linking to
     * {@code <library>/DispForm.aspx} was a 404 for every picture and document library item.
     */
    @Test
    public void test_getItemUrl_libraryFormsLiveUnderForms() {
        final ListItem item = new ListItem();
        item.setId("3");
        item.setWebUrl("https://example.sharepoint.com/sites/site-1/Pictures/photo.png");

        assertEquals("https://example.sharepoint.com/sites/site-1/Pictures/Forms/DispForm.aspx?ID=3",
                dataStore.getItemUrl("https://example.sharepoint.com/sites/site-1/Pictures", "pictureLibrary", item));
        assertEquals("https://example.sharepoint.com/sites/site-1/Shared%20Documents/Forms/DispForm.aspx?ID=3",
                dataStore.getItemUrl("https://example.sharepoint.com/sites/site-1/Shared%20Documents", "documentLibrary", item));
        assertEquals("https://example.sharepoint.com/sites/site-1/SitePages/Forms/DispForm.aspx?ID=3",
                dataStore.getItemUrl("https://example.sharepoint.com/sites/site-1/SitePages", "webPageLibrary", item));

        assertEquals("https://example.sharepoint.com/sites/site-1/Lists/List/DispForm.aspx?ID=3",
                dataStore.getItemUrl("https://example.sharepoint.com/sites/site-1/Lists/List", "genericList", item));
        assertEquals("https://example.sharepoint.com/sites/site-1/Events/DispForm.aspx?ID=3",
                dataStore.getItemUrl("https://example.sharepoint.com/sites/site-1/Events", "events", item));

        assertEquals(item.getWebUrl(), dataStore.getItemUrl(null, "pictureLibrary", item));
    }

    private static final class TestablePermissionHelper extends org.codelibs.fess.helper.PermissionHelper {
        void useSystemHelper(final org.codelibs.fess.helper.SystemHelper systemHelper) {
            this.systemHelper = systemHelper;
        }
    }

    /**
     * A malformed {@code exclude_pattern} used to be swallowed by {@code getPattern}, which
     * returned null; {@code isTargetItem} reads null as "no filtering", so every item the
     * operator asked to exclude was indexed and the job still reported success. Pins that the
     * crawl fails instead, once, before the first Graph call - not once per list item.
     */
    @Test
    public void test_storeData_malformedExcludePatternFailsBeforeAnyGraphCall() {
        final AtomicInteger clientsCreated = new AtomicInteger();
        final SharePointListDataStore testDataStore = new SharePointListDataStore() {
            @Override
            protected Microsoft365Client createClient(final DataStoreParams paramMap) {
                clientsCreated.incrementAndGet();
                throw new AssertionError("storeData must fail on the malformed pattern before creating a client");
            }
        };

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("exclude_pattern", ".*CONFIDENTIAL.*[");

        final DataStoreException e = assertThrows(DataStoreException.class,
                () -> testDataStore.storeData(new DataConfig(), null, paramMap, new HashMap<>(), new HashMap<>()));
        assertTrue("the failure must name the parameter, got: " + e.getMessage(), e.getMessage().contains("exclude_pattern"));
        assertTrue("the failure must carry the regex syntax error, got: " + e.getMessage(),
                e.getMessage().contains("Unclosed character class"));
        assertEquals("no Graph client may be created for a crawl that cannot honour its own filter", 0, clientsCreated.get());
    }

    /**
     * The half of the same defect that matters most: an item whose title the operator's
     * {@code exclude_pattern} was meant to keep out must never be admitted because the pattern
     * failed to compile.
     */
    @Test
    public void test_isTargetItem_malformedExcludePatternDoesNotFailOpen() {
        final SharePointListDataStore dataStore = new SharePointListDataStore();
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("exclude_pattern", ".*CONFIDENTIAL.*[");

        final ListItem item = new ListItem();
        item.setId("item-1");
        final FieldValueSet fields = new FieldValueSet();
        final Map<String, Object> additionalData = new HashMap<>();
        additionalData.put("Title", "Board Minutes 2026 CONFIDENTIAL");
        fields.setAdditionalData(additionalData);
        item.setFields(fields);

        assertThrows(DataStoreException.class, () -> dataStore.isTargetItem(paramMap, item));
    }

    /**
     * The counterpart: a well-formed pattern must still filter, and storeData must not reject a
     * configuration that sets neither pattern.
     */
    @Test
    public void test_validatePatterns_acceptsWellFormedAndAbsentPatterns() {
        final SharePointListDataStore dataStore = new SharePointListDataStore();

        dataStore.validatePatterns(new DataStoreParams());

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("include_pattern", ".*Report.*");
        paramMap.put("exclude_pattern", ".*Draft.*");
        dataStore.validatePatterns(paramMap);
    }

    /**
     * A Links list (template 103) hides the {@code Title} column, so Graph returns none of
     * {@code Title}, {@code LinkTitle} or {@code FileLeafRef} for its items and they were indexed
     * with a null title. SharePoint shows such an item under its {@code URL} column instead.
     */
    @Test
    public void test_processListItem_linksListItemTitleIsUrlDescription() {
        final ListItem item = parseListItem(
                "{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/Links/1_.000\",\"fields\":{\"id\":\"1\",\"ContentType\":\"Link\",\"Attachments\":false,"
                        + "\"URL\":{\"Description\":\"Contoso home\",\"Url\":\"https://contoso.example.com/\"},\"Comments\":\"memo\","
                        + "\"URLwMenu\":\"https://contoso.example.com/, Contoso home\",\"URLNoMenu\":\"https://contoso.example.com/, Contoso home\"}}");

        assertEquals("Contoso home", indexLinksListItemTitle(item));
    }

    /**
     * SharePoint displays the address itself for a link saved without a description.
     */
    @Test
    public void test_processListItem_linksListItemTitleIsUrlWithoutDescription() {
        final ListItem item = parseListItem(
                "{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/Links/1_.000\",\"fields\":{\"id\":\"1\",\"ContentType\":\"Link\","
                        + "\"URL\":{\"Description\":\" \",\"Url\":\"https://contoso.example.com/\"}}}");

        assertEquals("https://contoso.example.com/", indexLinksListItemTitle(item));
    }

    /**
     * include_pattern/exclude_pattern match the same title the item is indexed with; a Links list
     * item used to bypass both because its title resolved to nothing.
     */
    @Test
    public void test_isTargetItem_linksListItemIsMatchedByUrlDescription() {
        final ListItem item = parseListItem(
                "{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/Links/1_.000\",\"fields\":{\"id\":\"1\",\"ContentType\":\"Link\","
                        + "\"URL\":{\"Description\":\"Fabrikam portal\",\"Url\":\"https://fabrikam.example.com/\"}}}");

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("include_pattern", "Contoso.*");
        assertFalse(dataStore.isTargetItem(paramMap, item));

        paramMap.put("include_pattern", "Fabrikam.*");
        assertTrue(dataStore.isTargetItem(paramMap, item));
    }

    /**
     * A survey (template 102) keeps each answer in a column named after its question, so none of
     * {@code Body}, {@code Description}, {@code Comments} or {@code Notes} exists and its responses
     * were indexed with no content. storeList reads the list's columns once and hands the ones a
     * user fills in to processListItem.
     */
    @Test
    public void test_storeList_passesEditableVisibleColumnsAsContentColumns() throws Exception {
        final String columnsJson = "{\"value\":[" //
                + "{\"name\":\"ContentType\",\"displayName\":\"Content Type\",\"columnGroup\":\"_Hidden\",\"hidden\":false,\"readOnly\":false},"
                + "{\"name\":\"Title\",\"displayName\":\"Title\",\"hidden\":false,\"readOnly\":false,\"text\":{}},"
                + "{\"name\":\"_x8cea__x554f__x0031_\",\"displayName\":\"Question 1\",\"hidden\":false,\"readOnly\":false,\"text\":{}},"
                + "{\"name\":\"Created\",\"displayName\":\"Created\",\"hidden\":false,\"readOnly\":true,\"dateTime\":{}},"
                + "{\"name\":\"DisplayResponse\",\"displayName\":\"View Response\",\"hidden\":false,\"readOnly\":true},"
                + "{\"name\":\"Completed\",\"displayName\":\"Completed\",\"hidden\":true,\"readOnly\":true},"
                + "{\"name\":\"HiddenNote\",\"displayName\":\"Hidden Note\",\"hidden\":true,\"readOnly\":false,\"text\":{}},"
                + "{\"name\":\"_x8cea__x554f__x0033_\",\"displayName\":\"Question 3\",\"hidden\":false,\"readOnly\":false,"
                + "\"dateTime\":{\"displayAs\":\"default\",\"format\":\"dateOnly\"}},"
                + "{\"name\":\"_x8cea__x554f__x0032_\",\"displayName\":\"Question 2\",\"readOnly\":false,\"choice\":{}}]}";
        final String itemsJson = "{\"value\":[{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/Survey/1_.000\","
                + "\"fields\":{\"id\":\"1\",\"_x8cea__x554f__x0031_\":\"Answer one\"}}]}";

        final java.util.List<java.util.List<String>> passedColumns = new java.util.concurrent.CopyOnWriteArrayList<>();
        final ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (GraphMockServer server = new GraphMockServer();
                MockableMicrosoft365Client client = new MockableMicrosoft365Client(dummyParams())) {
            client.useServer(server.newGraphClient());
            server.enqueueJson(columnsJson);
            server.enqueueJson(itemsJson);

            final DataStoreParams paramMap = new DataStoreParams();
            paramMap.put("list_template_filter", "102");
            columnRecordingDataStore(passedColumns).storeList(new DataConfig(), new TestCallback(), new LinkedHashMap<>(), paramMap,
                    new HashMap<>(), new HashMap<>(), executor, client, site(), surveyList());
            executor.shutdown();
            assertTrue("the list item must have been processed", executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));

            assertEquals("/sites/site-1/lists/list-1/columns", server.takePath());
            assertTrue(server.takePath().startsWith("/sites/site-1/lists/list-1/items"));
        } finally {
            executor.shutdownNow();
        }

        assertEquals(java.util.List.of(java.util.List.of("_x8cea__x554f__x0031_", "_x8cea__x554f__x0032_")), passedColumns);
    }

    /**
     * A picture library reports FileType, ImageSize and PreviewOnForm as editable and visible, but
     * SharePoint fills them in from the image. An image with no description was indexed with its
     * file type and width as content, so those columns are not content columns.
     */
    @Test
    public void test_getContentColumns_skipsPictureLibraryComputedColumns() throws Exception {
        final String columnsJson = "{\"value\":[" //
                + "{\"name\":\"PreviewOnForm\",\"displayName\":\"Preview\",\"hidden\":false,\"readOnly\":false},"
                + "{\"name\":\"FileType\",\"displayName\":\"File Type\",\"hidden\":false,\"readOnly\":false},"
                + "{\"name\":\"ImageSize\",\"displayName\":\"Picture Size\",\"hidden\":false,\"readOnly\":false},"
                + "{\"name\":\"Description\",\"displayName\":\"Description\",\"hidden\":false,\"readOnly\":false,\"text\":{}},"
                + "{\"name\":\"Keywords\",\"displayName\":\"Keywords\",\"hidden\":false,\"readOnly\":false,\"text\":{}}]}";

        final List list = listWithTemplate("pictureLibrary");
        list.setId("list-1");
        list.setDisplayName("Pictures");
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "pictureLibrary");
        try (GraphMockServer server = new GraphMockServer();
                MockableMicrosoft365Client client = new MockableMicrosoft365Client(dummyParams())) {
            client.useServer(server.newGraphClient());
            server.enqueueJson(columnsJson);

            assertEquals(java.util.List.of("Description", "Keywords"), dataStore.getContentColumns(paramMap, client, site(), list));
            assertEquals("/sites/site-1/lists/list-1/columns", server.takePath());
        }
    }

    /**
     * A list whose items processListItem skips - here a document library without
     * {@code list_template_filter} - costs no columns request.
     */
    @Test
    public void test_storeList_doesNotReadColumnsOfAListWhoseItemsAreNotIndexed() throws Exception {
        final java.util.List<java.util.List<String>> passedColumns = new java.util.concurrent.CopyOnWriteArrayList<>();
        final ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        final java.util.List<String> paths = new ArrayList<>();
        try (GraphMockServer server = new GraphMockServer();
                MockableMicrosoft365Client client = new MockableMicrosoft365Client(dummyParams())) {
            client.useServer(server.newGraphClient());
            server.enqueueJson(
                    "{\"value\":[{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Shared%20Documents/a.docx\","
                            + "\"fields\":{\"id\":\"1\",\"FileLeafRef\":\"a.docx\"}}]}");
            // Queued defensively: a columns request made anyway completes instead of blocking.
            server.enqueueJson("{\"value\":[]}");

            final List list = listWithTemplate("documentLibrary");
            list.setId("list-1");
            list.setDisplayName("Documents");
            columnRecordingDataStore(passedColumns).storeList(new DataConfig(), new TestCallback(), new LinkedHashMap<>(),
                    new DataStoreParams(), new HashMap<>(), new HashMap<>(), executor, client, site(), list);
            executor.shutdown();
            assertTrue("the list item must have been handed over", executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));

            for (int i = 0; i < server.requestCount(); i++) {
                paths.add(server.takePath());
            }
        } finally {
            executor.shutdownNow();
        }

        assertFalse("no columns request may be made, but got: " + paths, paths.stream().anyMatch(path -> path.contains("/columns")));
        assertEquals(java.util.List.of(java.util.List.of()), passedColumns);
    }

    /**
     * A survey response's content is its answers, one per line, in column order.
     */
    @Test
    public void test_processListItem_surveyResponseContentIsItsAnswers() {
        final ListItem item = parseListItem("{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/Survey/1_.000\","
                + "\"fields\":{\"id\":\"1\",\"ContentType\":\"Survey\",\"_x8cea__x554f__x0031_\":\"Answer one\","
                + "\"_x8cea__x554f__x0032_\":\"Choice B\",\"AuthorLookupId\":\"12\",\"_UIVersionString\":\"1.0\",\"DisplayResponse\":\"1\","
                + "\"ItemChildCount\":\"0\",\"Completed\":\"1\"}}");

        assertEquals("Answer one\nChoice B",
                indexListItemContent(item, java.util.List.of("_x8cea__x554f__x0031_", "_x8cea__x554f__x0032_")));
    }

    /**
     * The columns are only a fallback: an item that has one of the fixed content fields keeps it as
     * its content.
     */
    @Test
    public void test_processListItem_fixedContentFieldWinsOverColumns() {
        final ListItem item = parseListItem("{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/Survey/1_.000\","
                + "\"fields\":{\"id\":\"1\",\"Comments\":\"A comment\",\"Memo\":\"A memo\"}}");

        assertEquals("A comment", indexListItemContent(item, java.util.List.of("Memo")));
    }

    /**
     * An Announcements list keeps its text in the rich text {@code Body} column, which Graph returns
     * as HTML: the content is its text, without the markup.
     */
    @Test
    public void test_processListItem_announcementBodyIsIndexedWithoutMarkup() {
        final ListItem item = parseListItem("{\"id\":\"1\",\"webUrl\":\"https://example.sharepoint.com/sites/site-1/Lists/News/1_.000\","
                + "\"fields\":{\"id\":\"1\",\"ContentType\":\"Announcement\",\"Title\":\"News\","
                + "\"Body\":\"<div class=\\\"ExternalClass3DDE414457044EB683C2C3AFFFEABE3C\\\"><div style=\\\"font-family&#58;Calibri, Arial, "
                + "Helvetica, sans-serif;font-size&#58;11pt;\\\">First line<br>Tom &amp; Jerry<br></div></div>\"}}");

        final String content = indexListItemContent(item, java.util.List.of("Body"));
        assertNotNull(content);
        assertFalse(content, content.contains("<"));
        assertFalse(content, content.contains("ExternalClass"));
        assertTrue(content, content.startsWith("First line"));
        assertTrue(content, content.endsWith("Tom & Jerry"));
    }

    /**
     * A rich text field left empty still holds its wrapping markup; it holds no text, so the next
     * content field is used.
     */
    @Test
    public void test_extractTextValue_skipsFieldWithOnlyMarkup() {
        final Map<String, Object> fields = new java.util.HashMap<>();
        fields.put("Body", "<div class=\"ExternalClassABC\"><div><br></div></div>");
        fields.put("Comments", "A comment");

        assertEquals("A comment", dataStore.extractTextValue(fields, "Body", "Description", "Comments", "Notes"));
        assertNull(dataStore.extractTextValue(fields, "Body", "Description"));
        assertEquals("5 < 10", dataStore.extractTextValue(Map.of("Notes", "5 < 10"), "Notes"));
    }

    /**
     * Only text is taken: a string, and the strings of a multi-choice array. Numbers, yes/no values,
     * objects such as a hyperlink, blank strings and absent columns contribute nothing.
     */
    @Test
    public void test_extractColumnValues_takesTextValuesOnly() {
        final ListItem item =
                parseListItem("{\"id\":\"1\",\"fields\":{\"Memo\":\" A memo \",\"Tags\":[\"Red\",\" \",\"Blue\"],\"Quantity\":5,"
                        + "\"Approved\":true,\"Link\":{\"Description\":\"Home\",\"Url\":\"https://example.com/\"},\"Empty\":\"\"}}");
        final Map<String, Object> fields = item.getFields().getAdditionalData();

        assertEquals("A memo\nRed\nBlue", dataStore.extractColumnValues(fields,
                java.util.List.of("Quantity", "Memo", "Approved", "Tags", "Link", "Empty", "Absent")));
        assertNull(dataStore.extractColumnValues(fields, java.util.List.of("Quantity", "Approved", "Link", "Empty")));
        assertEquals("Rich memo", dataStore.extractColumnValues(Map.of("Memo", "<div class=\"ExternalClassABC\"><p>Rich memo</p></div>"),
                java.util.List.of("Memo")));
        assertNull(dataStore.extractColumnValues(fields, java.util.List.of()));
    }

    private String indexListItemContent(final ListItem item, final java.util.List<String> contentColumns) {
        final org.codelibs.fess.helper.SystemHelper systemHelper = new org.codelibs.fess.helper.SystemHelper();
        ComponentUtil.register(systemHelper, "systemHelper");
        final org.codelibs.fess.helper.CrawlerStatsHelper crawlerStatsHelper = new org.codelibs.fess.helper.CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        final TestablePermissionHelper permissionHelper = new TestablePermissionHelper();
        permissionHelper.useSystemHelper(systemHelper);
        ComponentUtil.register(permissionHelper, "permissionHelper");

        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put("content", "item.content");

        // Same convertValue seam as test_processListItem_doesNotRequestSitePermissions.
        final SharePointListDataStore contentAwareDataStore = new SharePointListDataStore() {
            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                if ("item.content".equals(template) && resultMap.get(LIST_ITEM) instanceof final Map<?, ?> itemMap) {
                    return itemMap.get(LIST_ITEM_CONTENT);
                }
                return super.convertValue(scriptType, template, resultMap);
            }
        };

        final Map<String, Object> configMap = new LinkedHashMap<>();
        configMap.put(SharePointListDataStore.IGNORE_ERROR, Boolean.FALSE);

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "102");

        final TestCallback callback = new TestCallback();
        contentAwareDataStore.processListItem(new DataConfig(), callback, configMap, paramMap, scriptMap, new HashMap<>(), null, site(),
                surveyList(), item, contentColumns);

        assertEquals("processListItem must have indexed the item exactly once", 1, callback.getCount());
        return (String) callback.getLastDataMap().get("content");
    }

    private static SharePointListDataStore columnRecordingDataStore(final java.util.List<java.util.List<String>> passedColumns) {
        return new SharePointListDataStore() {
            @Override
            protected void processListItem(final DataConfig dataConfig, final IndexUpdateCallback callback,
                    final Map<String, Object> configMap, final DataStoreParams paramMap, final Map<String, String> scriptMap,
                    final Map<String, Object> defaultDataMap, final Microsoft365Client client, final Site site, final List list,
                    final ListItem item, final java.util.List<String> contentColumns) {
                passedColumns.add(contentColumns);
            }
        };
    }

    private static Site site() {
        final Site site = new Site();
        site.setId("site-1");
        site.setDisplayName("Site");
        site.setWebUrl("https://example.sharepoint.com/sites/site-1");
        return site;
    }

    private static List surveyList() {
        final List list = listWithTemplate("survey");
        list.setId("list-1");
        list.setDisplayName("Survey");
        list.setWebUrl("https://example.sharepoint.com/sites/site-1/Lists/Survey");
        return list;
    }

    /**
     * Deserializes a list item with Kiota's own JSON parser, so complex field values such as a
     * hyperlink column carry the runtime type Graph responses produce rather than a hand-built one.
     */
    private static ListItem parseListItem(final String json) {
        return new JsonParseNodeFactory().getParseNode("application/json", new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)))
                .getObjectValue(ListItem::createFromDiscriminatorValue);
    }

    private String indexLinksListItemTitle(final ListItem item) {
        final org.codelibs.fess.helper.SystemHelper systemHelper = new org.codelibs.fess.helper.SystemHelper();
        ComponentUtil.register(systemHelper, "systemHelper");
        final org.codelibs.fess.helper.CrawlerStatsHelper crawlerStatsHelper = new org.codelibs.fess.helper.CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        final TestablePermissionHelper permissionHelper = new TestablePermissionHelper();
        permissionHelper.useSystemHelper(systemHelper);
        ComponentUtil.register(permissionHelper, "permissionHelper");

        final Map<String, String> scriptMap = new HashMap<>();
        scriptMap.put("title", "item.title");

        // Same convertValue seam as test_processListItem_doesNotRequestSitePermissions.
        final SharePointListDataStore titleAwareDataStore = new SharePointListDataStore() {
            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                if ("item.title".equals(template) && resultMap.get(LIST_ITEM) instanceof final Map<?, ?> itemMap) {
                    return itemMap.get(LIST_ITEM_TITLE);
                }
                return super.convertValue(scriptType, template, resultMap);
            }
        };

        final Site site = new Site();
        site.setId("site-1");
        site.setDisplayName("Site");
        site.setWebUrl("https://example.sharepoint.com/sites/site-1");

        final List list = listWithTemplate("links");
        list.setId("list-1");
        list.setDisplayName("Links");
        list.setWebUrl("https://example.sharepoint.com/sites/site-1/Lists/Links");

        final Map<String, Object> configMap = new LinkedHashMap<>();
        configMap.put(SharePointListDataStore.IGNORE_ERROR, Boolean.FALSE);

        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("list_template_filter", "103");

        final TestCallback callback = new TestCallback();
        titleAwareDataStore.processListItem(new DataConfig(), callback, configMap, paramMap, scriptMap, new HashMap<>(), null, site, list,
                item, java.util.List.of());

        assertEquals("processListItem must have indexed the item exactly once", 1, callback.getCount());
        return (String) callback.getLastDataMap().get("title");
    }

    private static com.microsoft.graph.models.List listWithTemplate(final String template) {
        final com.microsoft.graph.models.ListInfo info = new com.microsoft.graph.models.ListInfo();
        info.setTemplate(template);
        final com.microsoft.graph.models.List list = new com.microsoft.graph.models.List();
        list.setList(info);
        return list;
    }

    private static class TestCallback implements IndexUpdateCallback {
        private int count = 0;
        private Map<String, Object> lastDataMap;

        @Override
        public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
            count++;
            lastDataMap = new HashMap<>(dataMap);
            logger.info("Stored document {}: {}", count, dataMap.get("url"));
        }

        @Override
        public long getExecuteTime() {
            return 0;
        }

        @Override
        public long getDocumentSize() {
            return 0;
        }

        @Override
        public void commit() {
            // do nothing
        }

        public int getCount() {
            return count;
        }

        public Map<String, Object> getLastDataMap() {
            return lastDataMap;
        }
    }

    /** With list_id and no site_id, the sites without the list are not failures, but a list found nowhere is. */
    @Test
    public void test_storeData_listIdWithoutSiteId() {
        for (final boolean found : new boolean[] { true, false }) {
            final CapturingFailureUrlService failureUrlService = CapturingFailureUrlService.empty();
            final Microsoft365Client client = mockTwoSites();
            final TestApiException notFound = new TestApiException(404);
            org.mockito.Mockito.when(client.getList("site-1", "list-1")).thenThrow(notFound);
            if (found) {
                final com.microsoft.graph.models.List list = new com.microsoft.graph.models.List();
                list.setId("list-1");
                org.mockito.Mockito.when(client.getList("site-2", "list-1")).thenReturn(list);
            } else {
                org.mockito.Mockito.when(client.getList("site-2", "list-1")).thenThrow(notFound);
            }
            final DataStoreParams paramMap = new DataStoreParams();
            paramMap.put("list_id", "list-1");

            if (found) {
                listStoreOf(client).storeData(new DataConfig(), null, paramMap, new HashMap<>(), new HashMap<>());
                assertEquals(0, failureUrlService.getStoredFailures().size());
            } else {
                assertThrows(DataStoreException.class,
                        () -> listStoreOf(client).storeData(new DataConfig(), null, paramMap, new HashMap<>(), new HashMap<>()));
                assertEquals(1, failureUrlService.getStoredFailures().size());
            }
        }
    }

    /** A list which is not open to the application is left out; one which fails for now fails the crawl at the end. */
    @Test
    public void test_storeData_listListingFailures() {
        for (final int status : new int[] { 403, 500 }) {
            final CapturingFailureUrlService failureUrlService = CapturingFailureUrlService.empty();
            final Microsoft365Client client = mockTwoSites();
            org.mockito.Mockito.doAnswer(invocation -> {
                final java.util.function.Consumer<com.microsoft.graph.models.List> consumer = invocation.getArgument(1);
                final com.microsoft.graph.models.List list = new com.microsoft.graph.models.List();
                list.setId("list-of-" + invocation.getArgument(0));
                consumer.accept(list);
                return null;
            }).when(client).getSiteLists(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any());
            final TestApiException failure = new TestApiException(status);
            org.mockito.Mockito.doThrow(failure)
                    .when(client)
                    .getListItems(org.mockito.ArgumentMatchers.eq("site-1"), org.mockito.ArgumentMatchers.eq("list-of-site-1"),
                            org.mockito.ArgumentMatchers.any());
            final DataStoreParams paramMap = new DataStoreParams();
            paramMap.put("ignore_error", status == 500 ? "true" : "false");

            if (status == 403) {
                listStoreOf(client).storeData(new DataConfig(), null, paramMap, new HashMap<>(), new HashMap<>());
            } else {
                assertThrows(DataStoreException.class,
                        () -> listStoreOf(client).storeData(new DataConfig(), null, paramMap, new HashMap<>(), new HashMap<>()));
            }
            org.mockito.Mockito.verify(client)
                    .getListItems(org.mockito.ArgumentMatchers.eq("site-2"), org.mockito.ArgumentMatchers.eq("list-of-site-2"),
                            org.mockito.ArgumentMatchers.any());
            assertEquals(1, failureUrlService.getStoredFailures().size());
        }
    }

    private static Microsoft365Client mockTwoSites() {
        final Microsoft365Client client = org.mockito.Mockito.mock(Microsoft365Client.class);
        final com.microsoft.graph.models.Site first = new com.microsoft.graph.models.Site();
        first.setId("site-1");
        final com.microsoft.graph.models.Site second = new com.microsoft.graph.models.Site();
        second.setId("site-2");
        org.mockito.Mockito.when(client.getSite("site-1")).thenReturn(first);
        org.mockito.Mockito.when(client.getSite("site-2")).thenReturn(second);
        org.mockito.Mockito.doAnswer(invocation -> {
            final java.util.function.Consumer<com.microsoft.graph.models.Site> consumer = invocation.getArgument(0);
            consumer.accept(first);
            consumer.accept(second);
            return null;
        }).when(client).getSites(org.mockito.ArgumentMatchers.any());
        return client;
    }

    private static SharePointListDataStore listStoreOf(final Microsoft365Client client) {
        return new SharePointListDataStore() {
            @Override
            protected Microsoft365Client createClient(final DataStoreParams paramMap) {
                return client;
            }
        };
    }
}
