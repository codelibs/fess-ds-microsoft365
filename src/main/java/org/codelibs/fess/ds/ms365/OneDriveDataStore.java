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

import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.CoreLibConstants;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.core.stream.StreamUtil;
import org.codelibs.fess.Constants;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.entity.ExtractData;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.crawler.exception.MaxLengthExceededException;
import org.codelibs.fess.crawler.filter.UrlFilter;
import org.codelibs.fess.crawler.helper.ContentLengthHelper;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client;
import org.codelibs.fess.ds.ms365.client.Microsoft365Client.SensitivityLabelEntry;
import org.codelibs.fess.ds.ms365.client.NextPageException;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreCrawlingException;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.mylasta.direction.FessConfig;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsAction;
import org.codelibs.fess.helper.CrawlerStatsHelper.StatsKeyObject;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;

import com.microsoft.graph.models.Drive;
import com.microsoft.graph.models.DriveItem;
import com.microsoft.graph.models.DriveItemCollectionResponse;
import com.microsoft.graph.models.Hashes;
import com.microsoft.graph.models.SensitivityLabel;
import com.microsoft.graph.models.SensitivityLabelAssignment;
import com.microsoft.kiota.ApiException;

/**
 * This class is a data store for crawling and indexing files in Microsoft OneDrive.
 * It supports crawling user drives, group drives, and shared document libraries.
 * It also handles file metadata, permissions, and content extraction.
 */
public class OneDriveDataStore extends Microsoft365DataStore {

    private static final Logger logger = LogManager.getLogger(OneDriveDataStore.class);

    /**
     * Default constructor.
     */
    public OneDriveDataStore() {
    }

    /** Default maximum size of a file to be crawled. */
    protected static final long DEFAULT_MAX_SIZE = -1L;

    /** Key for the current crawler type in the configuration map. */
    protected static final String CURRENT_CRAWLER = "current_crawler";
    /** Crawler type for group drives. */
    protected static final String CRAWLER_TYPE_GROUP = "group";
    /** Crawler type for user drives. */
    protected static final String CRAWLER_TYPE_USER = "user";
    /** Crawler type for shared drives. */
    protected static final String CRAWLER_TYPE_SHARED = "shared";
    /** Crawler type for a specific drive. */
    protected static final String CRAWLER_TYPE_DRIVE = "drive";
    /** Key for drive information in the configuration map. */
    protected static final String DRIVE_INFO = "drive_info";

    // parameters
    /** Parameter name for the maximum content length. */
    protected static final String MAX_CONTENT_LENGTH = "max_content_length";
    /** Parameter name for ignoring folders. */
    protected static final String IGNORE_FOLDER = "ignore_folder";
    /** Parameter name for supported MIME types. */
    protected static final String SUPPORTED_MIMETYPES = "supported_mimetypes";
    /** Parameter name for the drive ID. */
    protected static final String DRIVE_ID = "drive_id";
    /** Parameter name for enabling the shared documents drive crawler. */
    protected static final String SHARED_DOCUMENTS_DRIVE_CRAWLER = "shared_documents_drive_crawler";
    /** Parameter name for enabling the user drive crawler. */
    protected static final String USER_DRIVE_CRAWLER = "user_drive_crawler";
    /** Parameter name for enabling the group drive crawler. */
    protected static final String GROUP_DRIVE_CRAWLER = "group_drive_crawler";
    /** Parameter name for reading each file's sensitivity labels; see {@link SensitivityLabelPolicy}. */
    protected static final String SENSITIVITY_LABEL_ENABLED = "sensitivity_label_enabled";
    /** Configuration map key for the parsed {@link SensitivityLabelPolicy}, and the stem of its rule parameters. */
    protected static final String SENSITIVITY_LABEL_POLICY = "sensitivity_label_policy";
    /** Prefix of the per-label rule parameters, {@code sensitivity_label_policy.<label>=<action>[;<action>...]}. */
    protected static final String SENSITIVITY_LABEL_POLICY_PREFIX = SENSITIVITY_LABEL_POLICY + ".";
    /** Parameter name for what to do when a file's sensitivity labels cannot be read. */
    protected static final String SENSITIVITY_LABEL_FAILURE_POLICY = "sensitivity_label_failure_policy";
    /** Parameter name for the file extensions whose sensitivity labels are read; also the configuration map key for the parsed set. */
    protected static final String SENSITIVITY_LABEL_EXTENSIONS = "sensitivity_label_extensions";

    /** Index the file as if it were unlabeled when its labels cannot be read. */
    protected static final String POLICY_INDEX_WITHOUT_LABEL = "index_without_label";

    /** The file types sensitivity labels can be applied to in SharePoint and OneDrive: Office files and PDF. */
    protected static final String DEFAULT_SENSITIVITY_LABEL_EXTENSIONS =
            "doc,docx,docm,dot,dotx,dotm,xls,xlsx,xlsm,xlsb,xlt,xltx,xltm,ppt,pptx,pptm,pps,ppsx,ppsm,pot,potx,potm,pdf";

    // scripts
    /** Key for the file object in the script map. */
    protected static final String FILE = "file";
    /** Key for the file name in the script map. */
    protected static final String FILE_NAME = "name";
    /** Key for the file description in the script map. */
    protected static final String FILE_DESCRIPTION = "description";
    /** Key for the file contents in the script map. */
    protected static final String FILE_CONTENTS = "contents";
    /** Key for the file MIME type in the script map. */
    protected static final String FILE_MIMETYPE = "mimetype";
    /** Key for the file type in the script map. */
    protected static final String FILE_FILETYPE = "filetype";
    /** Key for the file creation date in the script map. */
    protected static final String FILE_CREATED = "created";
    /** Key for the file last modified date in the script map. */
    protected static final String FILE_LAST_MODIFIED = "last_modified";
    /** Key for the file size in the script map. */
    protected static final String FILE_SIZE = "size";
    /** Key for the file web URL in the script map. */
    protected static final String FILE_WEB_URL = "web_url";
    /** Key for the file URL in the script map. */
    protected static final String FILE_URL = "url";
    /** Key for the file roles in the script map. */
    protected static final String FILE_ROLES = "roles";
    /** Key for the file cTag in the script map. */
    protected static final String FILE_CTAG = "ctag";
    /** Key for the file eTag in the script map. */
    protected static final String FILE_ETAG = "etag";
    /** Key for the file ID in the script map. */
    protected static final String FILE_ID = "id";
    /** Key for the file WebDAV URL in the script map. */
    protected static final String FILE_WEBDAV_URL = "webdav_url";
    /** Key for the file location in the script map. */
    protected static final String FILE_LOCATION = "location";
    /** Key for the application that created the file in the script map. */
    protected static final String FILE_CREATEDBY_APPLICATION = "createdby_application";
    /** Key for the device that created the file in the script map. */
    protected static final String FILE_CREATEDBY_DEVICE = "createdby_device";
    /** Key for the user who created the file in the script map. */
    protected static final String FILE_CREATEDBY_USER = "createdby_user";
    /** Key for the deleted status of the file in the script map. */
    protected static final String FILE_DELETED = "deleted";
    /** Key for the file hashes in the script map. */
    protected static final String FILE_HASHES = "hashes";
    /** Key for the application that last modified the file in the script map. */
    protected static final String FILE_LAST_MODIFIEDBY_APPLICATION = "last_modifiedby_application";
    /** Key for the device that last modified the file in the script map. */
    protected static final String FILE_LAST_MODIFIEDBY_DEVICE = "last_modifiedby_device";
    /** Key for the user who last modified the file in the script map. */
    protected static final String FILE_LAST_MODIFIEDBY_USER = "last_modifiedby_user";
    /** Key for the file image in the script map. */
    protected static final String FILE_IMAGE = "image";
    /** Key for the file parent in the script map. */
    protected static final String FILE_PARENT = "parent";
    /** Key for the file parent ID in the script map. */
    protected static final String FILE_PARENT_ID = "parent_id";
    /** Key for the file parent name in the script map. */
    protected static final String FILE_PARENT_NAME = "parent_name";
    /** Key for the file parent path in the script map. */
    protected static final String FILE_PARENT_PATH = "parent_path";
    /** Key for the file photo in the script map. */
    protected static final String FILE_PHOTO = "photo";
    /** Key for the file publication in the script map. */
    protected static final String FILE_PUBLICATION = "publication";
    /** Key for the file search result in the script map. */
    protected static final String FILE_SEARCH_RESULT = "search_result";
    /** Key for the file special folder in the script map. */
    protected static final String FILE_SPECIAL_FOLDER = "special_folder";
    /** Key for the file video in the script map. */
    protected static final String FILE_VIDEO = "video";
    /** Key for the IDs of the file's sensitivity labels in the script map. */
    protected static final String FILE_SENSITIVITY_LABEL_IDS = "sensitivity_label_ids";
    /** Key for the names of the file's sensitivity labels in the script map. */
    protected static final String FILE_SENSITIVITY_LABEL_NAMES = "sensitivity_label_names";
    /** Key for whether any of the file's sensitivity labels applies encryption, in the script map. */
    protected static final String FILE_SENSITIVITY_LABEL_PROTECTED = "sensitivity_label_protected";

    /** Config map key for the number of files whose content could not be downloaded. */
    private static final String FAILED_DOWNLOAD_COUNT = "failed_download_count";

    /** The name of the extractor to use for file content. */
    protected String extractorName = "tikaExtractor";

    @Override
    protected String getName() {
        return this.getClass().getSimpleName();
    }

    @Override
    protected void storeData(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {

        // UrlFilterImpl.addInclude/addExclude drop a pattern that does not compile after one WARN,
        // which leaves the crawl running with no filter at all -- so a mistyped exclude_pattern
        // would index exactly what it was meant to keep out. Fail here instead, before the filter
        // is built.
        validatePatterns(paramMap);

        final Map<String, Object> configMap = new HashMap<>();
        configMap.put(MAX_CONTENT_LENGTH, getMaxSize(paramMap));
        configMap.put(IGNORE_FOLDER, isIgnoreFolder(paramMap));
        configMap.put(IGNORE_ERROR, isIgnoreError(paramMap));
        configMap.put(SUPPORTED_MIMETYPES, getSupportedMimeTypes(paramMap));
        configMap.put(URL_FILTER, getUrlFilter(paramMap));
        configMap.put(SENSITIVITY_LABEL_POLICY, getSensitivityLabelPolicy(paramMap));
        configMap.put(SENSITIVITY_LABEL_EXTENSIONS, getSensitivityLabelExtensions(paramMap));
        final AtomicInteger failedDownloadCount = new AtomicInteger();
        configMap.put(FAILED_DOWNLOAD_COUNT, failedDownloadCount);
        final AtomicInteger listingFailureCount = getListingFailureCount(configMap);
        if (logger.isDebugEnabled()) {
            logger.debug(
                    "OneDrive crawling started with configuration - MaxSize: {}, IgnoreFolder: {}, IgnoreError: {}, MimeTypes: {}, Threads: {}, IgnoreSystemLists: {}, IgnoreSystemLibraries: {}",
                    configMap.get(MAX_CONTENT_LENGTH), configMap.get(IGNORE_FOLDER), configMap.get(IGNORE_ERROR),
                    java.util.Arrays.toString((String[]) configMap.get(SUPPORTED_MIMETYPES)), paramMap.getAsString(NUMBER_OF_THREADS, "1"),
                    isIgnoreSystemLists(paramMap), isIgnoreSystemLibraries(paramMap));
        }

        final ReportingExecutor executorService = newFixedThreadPool(Integer.parseInt(paramMap.getAsString(NUMBER_OF_THREADS, "1")));
        try (final Microsoft365Client client = createClient(paramMap)) {
            if (isSharedDocumentsDriveCrawler(paramMap)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting shared documents drive crawling");
                }
                configMap.put(CURRENT_CRAWLER, CRAWLER_TYPE_SHARED);
                try {
                    storeSharedDocumentsDrive(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, executorService, client,
                            null);
                    if (logger.isDebugEnabled()) {
                        logger.debug("Completed shared documents drive crawling");
                    }
                } catch (final Exception e) {
                    logger.warn("Failed to crawl shared documents drive", e);
                    throw e;
                }
            }

            if (isUserDriveCrawler(paramMap)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting user drives crawling");
                }
                configMap.put(CURRENT_CRAWLER, CRAWLER_TYPE_USER);
                try {
                    storeUsersDrive(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, executorService, client);
                    if (logger.isDebugEnabled()) {
                        logger.debug("Completed user drives crawling");
                    }
                } catch (final Exception e) {
                    logger.warn("Failed to crawl user drives", e);
                    throw e;
                }
            }

            if (isGroupDriveCrawler(paramMap)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting group drives crawling");
                }
                configMap.put(CURRENT_CRAWLER, CRAWLER_TYPE_GROUP);
                try {
                    storeGroupsDrive(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, executorService, client);
                    if (logger.isDebugEnabled()) {
                        logger.debug("Completed group drives crawling");
                    }
                } catch (final Exception e) {
                    logger.warn("Failed to crawl group drives", e);
                    throw e;
                }
            }

            final String driveId = paramMap.getAsString(DRIVE_ID);
            if (StringUtil.isNotBlank(driveId)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Starting specific drive crawling for drive ID: {}", driveId);
                }
                configMap.put(CURRENT_CRAWLER, CRAWLER_TYPE_DRIVE);
                try {
                    final Drive drive = client.getDrive(driveId);
                    configMap.put(DRIVE_INFO, drive);
                    if (logger.isDebugEnabled()) {
                        logger.debug("Retrieved drive info - Name: {}, DriveType: {}, WebUrl: {}", drive.getName(), drive.getDriveType(),
                                drive.getWebUrl());
                    }
                    storeSharedDocumentsDrive(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, executorService, client,
                            driveId);
                    if (logger.isDebugEnabled()) {
                        logger.debug("Completed specific drive crawling for drive ID: {}", driveId);
                    }
                } catch (final Exception e) {
                    logger.warn("Failed to crawl drive with ID: {}", driveId, e);
                    throw e;
                }
            }

            handleListingFailures(dataConfig, client, getListingFailureCount(configMap));

            if (logger.isDebugEnabled()) {
                logger.debug("Shutting down thread executor.");
            }
            shutdownExecutor(executorService, paramMap);
        } finally {
            executorService.shutdownNow();
        }

        // returning normally would let Fess remove the documents of these files
        if (failedDownloadCount.get() > 0) {
            throw new DataStoreException(
                    "Failed to download the content of " + failedDownloadCount.get() + " file(s). See the failure URLs.");
        }
        checkListingFailures(listingFailureCount);
    }

    /**
     * Gets the URL filter from the data store parameters.
     *
     * @param paramMap The data store parameters.
     * @return The URL filter.
     */
    protected UrlFilter getUrlFilter(final DataStoreParams paramMap) {
        final UrlFilter urlFilter = ComponentUtil.getComponent(UrlFilter.class);
        final String include = paramMap.getAsString(INCLUDE_PATTERN);
        if (StringUtil.isNotBlank(include)) {
            urlFilter.addInclude(include);
        }
        final String exclude = paramMap.getAsString(EXCLUDE_PATTERN);
        if (StringUtil.isNotBlank(exclude)) {
            urlFilter.addExclude(exclude);
        }
        urlFilter.init(paramMap.getAsString(Constants.CRAWLING_INFO_ID));
        if (logger.isDebugEnabled()) {
            logger.debug("urlFilter: {}", urlFilter);
        }
        return urlFilter;
    }

    /**
     * Checks if the shared documents drive crawler is enabled.
     *
     * @param paramMap The data store parameters.
     * @return true if the shared documents drive crawler is enabled, false otherwise.
     */
    protected boolean isSharedDocumentsDriveCrawler(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(SHARED_DOCUMENTS_DRIVE_CRAWLER, Constants.TRUE));
    }

    /**
     * Checks if the user drive crawler is enabled.
     *
     * @param paramMap The data store parameters.
     * @return true if the user drive crawler is enabled, false otherwise.
     */
    protected boolean isUserDriveCrawler(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(USER_DRIVE_CRAWLER, Constants.TRUE));
    }

    /**
     * Checks if the group drive crawler is enabled.
     *
     * @param paramMap The data store parameters.
     * @return true if the group drive crawler is enabled, false otherwise.
     */
    protected boolean isGroupDriveCrawler(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(GROUP_DRIVE_CRAWLER, Constants.TRUE));
    }

    /**
     * Checks if folders should be ignored.
     *
     * @param paramMap The data store parameters.
     * @return true if folders should be ignored, false otherwise.
     */
    protected boolean isIgnoreFolder(final DataStoreParams paramMap) {
        return Constants.TRUE.equalsIgnoreCase(paramMap.getAsString(IGNORE_FOLDER, Constants.TRUE));
    }

    /**
     * Gets the maximum content length from the data store parameters.
     *
     * @param paramMap The data store parameters.
     * @return The maximum content length.
     */
    protected long getMaxSize(final DataStoreParams paramMap) {
        final String value = paramMap.getAsString(MAX_CONTENT_LENGTH);
        try {
            return StringUtil.isNotBlank(value) ? Long.parseLong(value) : DEFAULT_MAX_SIZE;
        } catch (final NumberFormatException e) {
            logger.warn("Failed to parse {}={}. Using {}.", MAX_CONTENT_LENGTH, value, DEFAULT_MAX_SIZE, e);
            return DEFAULT_MAX_SIZE;
        }
    }

    /**
     * Gets the supported MIME types from the data store parameters.
     *
     * @param paramMap The data store parameters.
     * @return An array of supported MIME types.
     */
    protected String[] getSupportedMimeTypes(final DataStoreParams paramMap) {
        return StreamUtil.split(paramMap.getAsString(SUPPORTED_MIMETYPES, ".*"), ",")
                .get(stream -> stream.map(String::trim).toArray(n -> new String[n]));
    }

    /**
     * Stores the shared documents drive.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param configMap The configuration map.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     * @param driveId The drive ID.
     */
    protected void storeSharedDocumentsDrive(final DataConfig dataConfig, final IndexUpdateCallback callback,
            final Map<String, Object> configMap, final DataStoreParams paramMap, final Map<String, String> scriptMap,
            final Map<String, Object> defaultDataMap, final ExecutorService executorService, final Microsoft365Client client,
            final String driveId) {
        if (logger.isDebugEnabled()) {
            logger.debug("Processing shared documents drive - requested driveId: {}", driveId);
        }

        if (driveId != null) {
            final Drive drive = (Drive) configMap.get(DRIVE_INFO);
            // the drive named by drive_id is what was asked for, so it is not skipped
            getDriveItemsInDrive(
                    dataConfig, client, drive, item -> executorService.execute(() -> processDriveItem(dataConfig, callback, configMap,
                            paramMap, scriptMap, defaultDataMap, client, drive, item, Collections.emptyList())),
                    getListingFailureCount(configMap), true);
        } else {
            client.getSites(site -> {
                if (logger.isDebugEnabled()) {
                    logger.debug("Processing site - Name: {}, ID: {}, WebUrl: {}", site.getName(), site.getId(), site.getWebUrl());
                }
                try {
                    client.getSiteDrives(site.getId(), !isIgnoreSystemLibraries(paramMap), drive -> {
                        if (logger.isDebugEnabled()) {
                            logger.debug("Processing drive in site {} - Name: {}, ID: {}, DriveType: {}, WebUrl: {}", site.getName(),
                                    drive.getName(), drive.getId(), drive.getDriveType(), drive.getWebUrl());
                        }
                        if (!isTargetDrive(paramMap, drive)) {
                            if (logger.isDebugEnabled()) {
                                logger.debug("Skipping drive in site {} - Name: {}, DriveType: {}, WebUrl: {}", site.getName(),
                                        drive.getName(), drive.getDriveType(), drive.getWebUrl());
                            }
                            return;
                        }
                        getDriveItemsInDrive(dataConfig, client, drive, item -> {
                            if (logger.isDebugEnabled()) {
                                logger.debug("Processing drive item in drive {} - Name: {}, ID: {}, WebUrl: {}", drive.getName(),
                                        item.getName(), item.getId(), item.getWebUrl());
                            }
                            executorService.execute(() -> {
                                if (logger.isDebugEnabled()) {
                                    logger.debug("Starting to process drive item: {} - Name: {}", item.getWebUrl(), item.getName());
                                }
                                processDriveItem(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, client, drive, item,
                                        Collections.emptyList());
                            });
                        }, getListingFailureCount(configMap), false);
                    });
                } catch (final Exception e) {
                    logger.warn("Failed to process drive for site: {} (ID: {})", site.getName(), site.getId(), e);
                    handleListingFailure(dataConfig, getListingFailureCount(configMap),
                            getListingUrl(site.getWebUrl(), "sites/" + site.getId() + "/drives"), e, false);
                }
            });
        }
    }

    /**
     * Decides whether a site's drive should be crawled.
     * <p>{@code GET /sites} also returns every user's personal site, whose drive is that user's
     * OneDrive ({@code business}); only document libraries belong to this crawl.</p>
     *
     * @param paramMap the data store parameters
     * @param drive the drive to evaluate
     * @return true if the drive should be crawled
     */
    protected boolean isTargetDrive(final DataStoreParams paramMap, final Drive drive) {
        return Microsoft365Constants.DOCUMENT_LIBRARY.equals(drive.getDriveType())
                && (!isIgnoreSystemLibraries(paramMap) || !isSystemLibrary(drive));
    }

    /**
     * Stores the users' drives.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param configMap The configuration map.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     */
    protected void storeUsersDrive(final DataConfig dataConfig, final IndexUpdateCallback callback, final Map<String, Object> configMap,
            final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
            final ExecutorService executorService, final Microsoft365Client client) {
        if (logger.isDebugEnabled()) {
            logger.debug("Starting user drives crawling - retrieving licensed users");
        }

        getLicensedUsers(client, user -> {
            final String userId = user.getId();
            final String displayName = user.getDisplayName();
            if (logger.isDebugEnabled()) {
                logger.debug("Processing user drive for: {} (ID: {})", displayName, userId);
            }

            try {
                final Drive userDrive = client.getUserDrive(userId);
                if (logger.isDebugEnabled()) {
                    logger.debug("Retrieved drive for user {} - Drive Name: {}, Drive ID: {}, DriveType: {}, System: {}", displayName,
                            userDrive.getName(), userDrive.getId(), userDrive.getDriveType(), isSystemLibrary(userDrive));
                }
                getDriveItemsInDrive(dataConfig, client, userDrive, item -> {
                    if (logger.isDebugEnabled()) {
                        logger.debug("Processing drive item in user {}'s drive - Name: {}, ID: {}, WebUrl: {}", displayName, item.getName(),
                                item.getId(), item.getWebUrl());
                    }
                    executorService.execute(() -> {
                        if (logger.isDebugEnabled()) {
                            logger.debug("Starting to process drive item: {} - Name: {}", item.getWebUrl(), item.getName());
                        }
                        processDriveItem(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, client, userDrive, item,
                                getUserRoles(user));
                    });
                }, getListingFailureCount(configMap), false);

                if (logger.isDebugEnabled()) {
                    logger.debug("Successfully initiated processing for user {}'s drive", displayName);
                }
            } catch (final Exception e) {
                logger.warn("Failed to process drive for user: {} (ID: {})", displayName, userId, e);
                handleDriveFailure(dataConfig, configMap, getListingUrl(null, "users/" + userId + "/drive"), e);
            }
        });
    }

    /**
     * Stores the groups' drives.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param configMap The configuration map.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param client The Microsoft365Client.
     */
    protected void storeGroupsDrive(final DataConfig dataConfig, final IndexUpdateCallback callback, final Map<String, Object> configMap,
            final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
            final ExecutorService executorService, final Microsoft365Client client) {
        if (logger.isDebugEnabled()) {
            logger.debug("Starting group drives crawling - retrieving Microsoft 365 groups");
        }

        getMicrosoft365Groups(client, group -> {
            final String groupId = group.getId();
            final String displayName = group.getDisplayName();
            if (logger.isDebugEnabled()) {
                logger.debug("Processing group drive for: {} (ID: {})", displayName, groupId);
            }

            try {
                final Drive groupDrive = client.getGroupDrive(groupId);
                if (logger.isDebugEnabled()) {
                    logger.debug("Retrieved drive for group {} - Drive Name: {}, Drive ID: {}, DriveType: {}, System: {}", displayName,
                            groupDrive.getName(), groupDrive.getId(), groupDrive.getDriveType(), isSystemLibrary(groupDrive));
                }
                getDriveItemsInDrive(dataConfig, client, groupDrive, item -> {
                    if (logger.isDebugEnabled()) {
                        logger.debug("Processing drive item in group {}'s drive - Name: {}, ID: {}, WebUrl: {}", displayName,
                                item.getName(), item.getId(), item.getWebUrl());
                    }
                    executorService.execute(() -> {
                        if (logger.isDebugEnabled()) {
                            logger.debug("Starting to process drive item: {} - Name: {}", item.getWebUrl(), item.getName());
                        }
                        processDriveItem(dataConfig, callback, configMap, paramMap, scriptMap, defaultDataMap, client, groupDrive, item,
                                getGroupRoles(group));
                    });
                }, getListingFailureCount(configMap), false);

                if (logger.isDebugEnabled()) {
                    logger.debug("Successfully initiated processing for group {}'s drive", displayName);
                }
            } catch (final Exception e) {
                logger.warn("Failed to process drive for group: {} (ID: {})", displayName, groupId, e);
                handleDriveFailure(dataConfig, configMap, getListingUrl(null, "groups/" + groupId + "/drive"), e);
            }
        });
    }

    /**
     * Records a user's or group's drive which could not be resolved. Graph answers 400 for a user without a
     * SharePoint plan ("Unable to retrieve user's mysite URL."), so that answer does not fail the crawl here.
     */
    private void handleDriveFailure(final DataConfig dataConfig, final Map<String, Object> configMap, final String url, final Exception e) {
        if (e instanceof final ApiException apiException && apiException.getResponseStatusCode() == 400) {
            ComponentUtil.getComponent(FailureUrlService.class).store(dataConfig, e.getClass().getCanonicalName(), url, e);
            return;
        }
        handleListingFailure(dataConfig, getListingFailureCount(configMap), url, e, false);
    }

    /**
     * Processes a drive item.
     *
     * @param dataConfig The data configuration.
     * @param callback The index update callback.
     * @param configMap The configuration map.
     * @param paramMap The data store parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param client The Microsoft365Client.
     * @param drive The drive that holds the item.
     * @param item The drive item.
     * @param roles The roles.
     */
    protected void processDriveItem(final DataConfig dataConfig, final IndexUpdateCallback callback, final Map<String, Object> configMap,
            final DataStoreParams paramMap, final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap,
            final Microsoft365Client client, final Drive drive, final DriveItem item, final List<String> roles) {
        final String driveId = drive.getId();
        final boolean isFolder = item.getFolder() != null;
        final CrawlerStatsHelper crawlerStatsHelper = ComponentUtil.getCrawlerStatsHelper();
        final String mimetype;
        final Hashes hashes;
        final Map<String, Object> dataMap = new HashMap<>(defaultDataMap);
        final StatsKeyObject statsKey = new StatsKeyObject(item.getWebUrl());
        final DataStoreParams localParams = newStatsParams(paramMap, statsKey);
        try {
            crawlerStatsHelper.begin(statsKey);
            if (((Boolean) configMap.get(IGNORE_FOLDER)).booleanValue() && isFolder) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Ignoring folder item (IGNORE_FOLDER=true): {} - Name: {}", item.getWebUrl(), item.getName());
                }
                crawlerStatsHelper.discard(statsKey);
                return;
            }

            if (item.getFile() != null) {
                mimetype = item.getFile().getMimeType();
                hashes = item.getFile().getHashes();
            } else {
                mimetype = "application/octet-stream";
                hashes = null;
            }

            final String[] supportedMimeTypes = (String[]) configMap.get(SUPPORTED_MIMETYPES);
            if (!Stream.of(supportedMimeTypes).anyMatch(mimetype::matches)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Mimetype {} not supported for indexing - Item: {} ({})", mimetype, item.getName(), item.getWebUrl());
                }
                crawlerStatsHelper.discard(statsKey);
                return;
            }

            final String url = getUrl(configMap, paramMap, drive, item);
            final UrlFilter urlFilter = (UrlFilter) configMap.get(URL_FILTER);
            if (urlFilter != null && !urlFilter.match(url)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("URL filter rejected item: {} - Original URL: {}", url, item.getWebUrl());
                }
                crawlerStatsHelper.discard(statsKey);
                return;
            }

            final SensitivityLabelPolicy labelPolicy = (SensitivityLabelPolicy) configMap.get(SENSITIVITY_LABEL_POLICY);
            List<SensitivityLabelPolicy.Label> labels = Collections.emptyList();
            SensitivityLabelPolicy.Decision labelDecision = SensitivityLabelPolicy.Decision.NONE;
            if (labelPolicy != null) {
                if (isSensitivityLabelTarget(configMap, item)) {
                    labels = getDriveItemSensitivityLabels(client, driveId, item, labelPolicy, paramMap);
                }
                labelDecision = labelPolicy.decide(labels);
                if (labelDecision.skip()) {
                    logger.info("Skipping {}: the sensitivity label policy excludes its labels {}", url,
                            labels.stream().map(SensitivityLabelPolicy.Label::displayName).collect(Collectors.toList()));
                    crawlerStatsHelper.discard(statsKey);
                    return;
                }
            }
            final boolean fetchContent = !labelDecision.noContent();

            final Long size = item.getSize();
            logger.info("Crawling OneDrive item - URL: {}, Name: {}, Size: {} bytes, MimeType: {}", url, item.getName(), size, mimetype);

            final boolean ignoreError = (Boolean) configMap.get(IGNORE_ERROR);

            final Map<String, Object> resultMap = new LinkedHashMap<>(paramMap.asMap());
            final Map<String, Object> filesMap = new HashMap<>();

            long maxContentLength = (Long) configMap.get(MAX_CONTENT_LENGTH);
            if (maxContentLength < 0) {
                try {
                    final ContentLengthHelper contentLengthHelper = ComponentUtil.getComponent("contentLengthHelper");
                    maxContentLength = contentLengthHelper.getMaxLength(mimetype);
                } catch (final Exception e) {
                    logger.warn("Failed to get maxContentLength.", e);
                }
            }
            if (fetchContent && maxContentLength >= 0 && size != null && size.longValue() > maxContentLength) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Content length exceeded for item: {} - Size: {} bytes, Max: {} bytes", item.getName(), size,
                            maxContentLength);
                }
                throw new MaxLengthExceededException(
                        "The content length (" + size + " byte) is over " + maxContentLength + " byte. The url is " + item.getWebUrl());
            }

            final String filetype = ComponentUtil.getFileTypeHelper().get(mimetype);
            filesMap.put(FILE_NAME, item.getName());
            filesMap.put(FILE_DESCRIPTION, item.getDescription() != null ? item.getDescription() : StringUtil.EMPTY);

            if (fetchContent) {
                filesMap.put(FILE_CONTENTS, getDriveItemContents(client, driveId, item, maxContentLength, ignoreError));
            } else {
                if (logger.isDebugEnabled()) {
                    logger.debug("Not downloading the content of {}: the sensitivity label policy indexes it without content", url);
                }
                filesMap.put(FILE_CONTENTS, StringUtil.EMPTY);
            }
            filesMap.put(FILE_MIMETYPE, mimetype);
            filesMap.put(FILE_FILETYPE, filetype);
            filesMap.put(FILE_CREATED, item.getCreatedDateTime());
            filesMap.put(FILE_LAST_MODIFIED, item.getLastModifiedDateTime());
            filesMap.put(FILE_SIZE, size);
            filesMap.put(FILE_WEB_URL, item.getWebUrl());
            filesMap.put(FILE_URL, url);
            filesMap.put(FILE_CTAG, item.getCTag());
            filesMap.put(FILE_ETAG, item.getETag());
            filesMap.put(FILE_ID, item.getId());
            filesMap.put(FILE_WEBDAV_URL, item.getWebDavUrl());
            filesMap.put(FILE_LOCATION, item.getLocation());
            filesMap.put(FILE_CREATEDBY_APPLICATION, item.getCreatedBy() != null ? item.getCreatedBy().getApplication() : null);
            filesMap.put(FILE_CREATEDBY_DEVICE, item.getCreatedBy() != null ? item.getCreatedBy().getDevice() : null);
            filesMap.put(FILE_CREATEDBY_USER, item.getCreatedBy() != null ? item.getCreatedBy().getUser() : null);
            filesMap.put(FILE_DELETED, item.getDeleted());
            filesMap.put(FILE_HASHES, hashes);
            filesMap.put(FILE_LAST_MODIFIEDBY_APPLICATION,
                    item.getLastModifiedBy() != null ? item.getLastModifiedBy().getApplication() : null);
            filesMap.put(FILE_LAST_MODIFIEDBY_DEVICE, item.getLastModifiedBy() != null ? item.getLastModifiedBy().getDevice() : null);
            filesMap.put(FILE_LAST_MODIFIEDBY_USER, item.getLastModifiedBy() != null ? item.getLastModifiedBy().getUser() : null);
            filesMap.put(FILE_IMAGE, item.getImage());
            filesMap.put(FILE_PARENT, item.getParentReference());
            filesMap.put(FILE_PARENT_ID, item.getParentReference() != null ? item.getParentReference().getId() : null);
            filesMap.put(FILE_PARENT_NAME, item.getParentReference() != null ? item.getParentReference().getName() : null);
            filesMap.put(FILE_PARENT_PATH, item.getParentReference() != null ? item.getParentReference().getPath() : null);
            filesMap.put(FILE_PHOTO, item.getPhoto());
            filesMap.put(FILE_PUBLICATION, item.getPublication());
            filesMap.put(FILE_SEARCH_RESULT, item.getSearchResult());
            filesMap.put(FILE_SPECIAL_FOLDER, item.getSpecialFolder() != null ? item.getSpecialFolder().getName() : null);
            filesMap.put(FILE_VIDEO, item.getVideo());
            if (labelPolicy != null) {
                filesMap.put(FILE_SENSITIVITY_LABEL_IDS,
                        labels.stream().map(SensitivityLabelPolicy.Label::id).collect(Collectors.toList()));
                filesMap.put(FILE_SENSITIVITY_LABEL_NAMES,
                        labels.stream().map(SensitivityLabelPolicy.Label::displayName).collect(Collectors.toList()));
                filesMap.put(FILE_SENSITIVITY_LABEL_PROTECTED, labels.stream().anyMatch(l -> Boolean.TRUE.equals(l.hasProtection())));
            }

            final List<String> fileRoles = getDriveItemPermissions(client, driveId, item, paramMap);
            roles.forEach(fileRoles::add);
            fileRoles.addAll(getDefaultPermissions(paramMap));
            filesMap.put(FILE_ROLES, labelDecision
                    .applyRoles(mergeDefaultRoles(fileRoles, defaultDataMap).stream().distinct().collect(Collectors.toList())));

            resultMap.put(FILE, filesMap);

            crawlerStatsHelper.record(statsKey, StatsAction.PREPARED);

            if (logger.isDebugEnabled()) {
                logger.debug("Prepared file data for indexing - Name: {}, Size: {} bytes, Permissions count: {}, URL: {}",
                        filesMap.get(FILE_NAME), filesMap.get(FILE_SIZE),
                        filesMap.get(FILE_ROLES) instanceof List ? ((List<?>) filesMap.get(FILE_ROLES)).size() : 0, filesMap.get(FILE_URL));
            }

            final String scriptType = getScriptType(paramMap);
            for (final Map.Entry<String, String> entry : scriptMap.entrySet()) {
                final Object convertValue = convertValue(scriptType, entry.getValue(), resultMap);
                if (convertValue != null) {
                    dataMap.put(entry.getKey(), convertValue);
                }
            }

            crawlerStatsHelper.record(statsKey, StatsAction.EVALUATED);

            if (labelDecision.allowedRoles() != null && !restrictRoleField(dataMap, labelDecision)) {
                logger.info("Skipping {}: none of its roles is allowed by the sensitivity label policy {}", url,
                        labelDecision.allowedRoles());
                crawlerStatsHelper.discard(statsKey);
                return;
            }

            if (logger.isDebugEnabled()) {
                logger.debug("Final data map prepared for indexing - Fields count: {}, URL: {}", dataMap.size(), dataMap.get("url"));
            }

            if (dataMap.get("url") instanceof final String statsUrl) {
                statsKey.setUrl(statsUrl);
            }

            callback.store(localParams, dataMap);
            crawlerStatsHelper.record(statsKey, StatsAction.FINISHED);
        } catch (final CrawlingAccessException e) {
            // a file which cannot be downloaded at all, such as one flagged as malware, does not fail the crawl
            if (e instanceof ContentDownloadException && Microsoft365Client.isTransientFailure(e.getCause())) {
                ((AtomicInteger) configMap.get(FAILED_DOWNLOAD_COUNT)).incrementAndGet();
            }
            logger.warn("Crawling Access Exception at : {}", item.getWebUrl(), e);
            handleCrawlingException(dataConfig, crawlerStatsHelper, statsKey, item.getWebUrl(), e);
        } catch (final Throwable t) {
            // deliberately not the CrawlingAccessException arm's text: this was the only one of
            // the six data stores whose two arms could not be told apart in the crawler log.
            logger.warn("Processing exception at : {}", item.getWebUrl(), t);
            handleCrawlingThrowable(dataConfig, crawlerStatsHelper, statsKey, item.getWebUrl(), t);
        } finally {
            crawlerStatsHelper.done(statsKey);
        }
    }

    /**
     * Narrows the role field of the document about to be stored to the roles the sensitivity label
     * policy allows.
     *
     * <p>{@code file.roles} is already narrowed, but the role field is whatever the script map
     * made of it, or the data config's own permissions when the script map does not set it. It is
     * narrowed again here so that no script can widen a restricted file's ACL.</p>
     *
     * @param dataMap the document about to be stored
     * @param decision the sensitivity label decision for the file, with a non-null {@code allowedRoles}
     * @return {@code false} when no role is left, so the file must not be indexed
     */
    protected boolean restrictRoleField(final Map<String, Object> dataMap, final SensitivityLabelPolicy.Decision decision) {
        final String roleField = ComponentUtil.getFessConfig().getIndexFieldRole();
        final Object value = dataMap.get(roleField);
        final List<String> roles = new ArrayList<>();
        if (value instanceof final Iterable<?> values) {
            values.forEach(v -> {
                if (v != null) {
                    roles.add(v.toString());
                }
            });
        } else if (value instanceof final Object[] values) {
            Stream.of(values).filter(v -> v != null).map(Object::toString).forEach(roles::add);
        } else if (value != null) {
            roles.add(value.toString());
        }
        final List<String> allowed = decision.applyRoles(roles);
        if (allowed.isEmpty()) {
            return false;
        }
        dataMap.put(roleField, allowed);
        return true;
    }

    /**
     * Builds the sensitivity label policy for this crawl from the
     * {@code sensitivity_label_policy.<label>=<action>[;<action>...]} parameters.
     *
     * <p>Each rule is a parameter of its own because the data config's parameters are read one
     * {@code key=value} per line, so a single parameter cannot hold several lines.</p>
     *
     * @param paramMap The data store parameters.
     * @return the parsed policy, or {@code null} when {@link #SENSITIVITY_LABEL_ENABLED} is not {@code true}
     * @throws DataStoreException if a rule is malformed, or the rules are given as a bare {@link #SENSITIVITY_LABEL_POLICY} parameter
     */
    protected SensitivityLabelPolicy getSensitivityLabelPolicy(final DataStoreParams paramMap) {
        final String rules = paramMap.asMap()
                .entrySet()
                .stream()
                .filter(e -> e.getKey().startsWith(SENSITIVITY_LABEL_POLICY_PREFIX))
                .sorted(Map.Entry.comparingByKey())
                .map(e -> e.getKey().substring(SENSITIVITY_LABEL_POLICY_PREFIX.length()) + "=" + (e.getValue() != null ? e.getValue() : ""))
                .collect(Collectors.joining("\n"));
        final boolean bareParameter = paramMap.containsKey(SENSITIVITY_LABEL_POLICY);
        if (!Constants.TRUE.equalsIgnoreCase(StringUtils.trim(paramMap.getAsString(SENSITIVITY_LABEL_ENABLED, Constants.FALSE)))) {
            if (!rules.isEmpty() || bareParameter) {
                logger.warn("{}* is ignored because {} is not true.", SENSITIVITY_LABEL_POLICY_PREFIX, SENSITIVITY_LABEL_ENABLED);
            }
            return null;
        }
        if (bareParameter) {
            throw new DataStoreException("Invalid " + SENSITIVITY_LABEL_POLICY + ": write each rule as " + SENSITIVITY_LABEL_POLICY_PREFIX
                    + "<label>=<action>.");
        }
        try {
            return SensitivityLabelPolicy.parse(rules, ComponentUtil.getPermissionHelper()::encode);
        } catch (final IllegalArgumentException e) {
            // A rule that does not parse must stop the crawl: ignoring it would index exactly
            // the files it was written to exclude or restrict.
            throw new DataStoreException("Invalid " + SENSITIVITY_LABEL_POLICY + ": " + e.getMessage(), e);
        }
    }

    /**
     * Gets the file extensions whose sensitivity labels are read.
     *
     * @param paramMap The data store parameters.
     * @return the lower-cased extensions, without the leading dot
     */
    protected Set<String> getSensitivityLabelExtensions(final DataStoreParams paramMap) {
        String value = paramMap.getAsString(SENSITIVITY_LABEL_EXTENSIONS);
        if (StringUtil.isBlank(value)) {
            value = DEFAULT_SENSITIVITY_LABEL_EXTENSIONS;
        }
        return Arrays.stream(value.split(","))
                .map(s -> s.trim().toLowerCase(Locale.ROOT))
                .map(s -> s.startsWith(".") ? s.substring(1) : s)
                .filter(StringUtil::isNotBlank)
                .collect(Collectors.toSet());
    }

    /**
     * Checks whether the sensitivity labels of a drive item should be read.
     *
     * @param configMap The configuration map.
     * @param item The drive item.
     * @return {@code true} for a file whose extension is in {@link #SENSITIVITY_LABEL_EXTENSIONS}
     */
    @SuppressWarnings("unchecked")
    protected boolean isSensitivityLabelTarget(final Map<String, Object> configMap, final DriveItem item) {
        if (item.getFile() == null || item.getName() == null) {
            return false;
        }
        final int pos = item.getName().lastIndexOf('.');
        if (pos < 0) {
            return false;
        }
        final Set<String> extensions = (Set<String>) configMap.get(SENSITIVITY_LABEL_EXTENSIONS);
        return extensions != null && extensions.contains(item.getName().substring(pos + 1).toLowerCase(Locale.ROOT));
    }

    /**
     * Reads the sensitivity labels of a drive item and the definitions of those labels.
     *
     * @param client The Microsoft365Client.
     * @param driveId The drive ID.
     * @param item The drive item.
     * @param policy The sensitivity label policy.
     * @param paramMap The data store parameters, consulted for {@link #SENSITIVITY_LABEL_FAILURE_POLICY}.
     * @return the labels; empty for an unlabeled file. Under {@link #POLICY_INDEX_WITHOUT_LABEL}, a label whose
     *         definition is needed but could not be read is returned unresolved, and no label is returned when the
     *         file's labels could not be read at all
     * @throws SensitivityLabelUnavailableException when they could not be read, under {@link #POLICY_SKIP} or an
     *         unrecognized policy value
     */
    protected List<SensitivityLabelPolicy.Label> getDriveItemSensitivityLabels(final Microsoft365Client client, final String driveId,
            final DriveItem item, final SensitivityLabelPolicy policy, final DataStoreParams paramMap) {
        final String target = item.getWebUrl() != null ? item.getWebUrl() : item.getName();
        final List<SensitivityLabelAssignment> assignments;
        try {
            assignments = client.extractSensitivityLabels(driveId, item.getId());
        } catch (final Exception e) {
            handleSensitivityLabelFailure(paramMap, target, "its sensitivity labels could not be read", e);
            return Collections.emptyList();
        }
        final List<SensitivityLabelPolicy.Label> labels = new ArrayList<>();
        for (final SensitivityLabelAssignment assignment : assignments) {
            if (assignment == null || StringUtil.isBlank(assignment.getSensitivityLabelId())) {
                continue;
            }
            final String labelId = assignment.getSensitivityLabelId();
            final SensitivityLabelEntry entry = client.getSensitivityLabel(labelId);
            final SensitivityLabelPolicy.Label label;
            if (entry != null && entry.label() != null) {
                final SensitivityLabel definition = entry.label();
                final SensitivityLabel parent = entry.parent();
                label = new SensitivityLabelPolicy.Label(labelId, Arrays.asList(definition.getDisplayName(), definition.getName()),
                        definition.getHasProtection(), true, parent != null ? parent.getId() : null,
                        parent != null ? Arrays.asList(parent.getDisplayName(), parent.getName()) : null);
            } else {
                label = SensitivityLabelPolicy.Label.unresolved(labelId);
            }
            if (!policy.canEvaluate(label)) {
                handleSensitivityLabelFailure(paramMap, target, "the definition of its sensitivity label " + labelId
                        + " could not be read, and the label policy has rules that could match it through its definition", null);
                // Under index_without_label the label is kept as unresolved, so the * rule still
                // applies to it and its ID is still indexed.
            }
            labels.add(label);
        }
        if (logger.isDebugEnabled()) {
            logger.debug("Sensitivity labels of {}: {}", target, labels);
        }
        return labels;
    }

    /**
     * Applies {@link #SENSITIVITY_LABEL_FAILURE_POLICY} after a file's labels could not be read.
     *
     * <p>Returns normally only under {@link #POLICY_INDEX_WITHOUT_LABEL}, in which case the caller
     * indexes the file as if it were unlabeled.</p>
     *
     * @param paramMap The data store parameters.
     * @param target The URL or name of the file, for the log and the failure record.
     * @param reason Why the labels are not available.
     * @param cause The failure that prevented the lookup, or {@code null}.
     * @throws SensitivityLabelUnavailableException under {@link #POLICY_SKIP} or an unrecognized policy value
     */
    protected void handleSensitivityLabelFailure(final DataStoreParams paramMap, final String target, final String reason,
            final Exception cause) {
        final String value = paramMap.getAsString(SENSITIVITY_LABEL_FAILURE_POLICY, POLICY_SKIP);
        final String policy = value == null ? POLICY_SKIP : value.trim();
        if (POLICY_INDEX_WITHOUT_LABEL.equalsIgnoreCase(policy)) {
            logger.warn("Indexing {} as unlabeled: {}.", target, reason, cause);
            return;
        }
        if (!POLICY_SKIP.equalsIgnoreCase(policy)) {
            logger.warn("Unknown {} value '{}'; treating it as '{}'.", SENSITIVITY_LABEL_FAILURE_POLICY, policy, POLICY_SKIP);
        }
        throw new SensitivityLabelUnavailableException("Skipped " + target + ": " + reason, cause);
    }

    /**
     * Gets the URL for a drive item.
     * <p>
     * A {@code webUrl} that is not a {@code /_layouts/} viewer URL is returned as it is. Otherwise a
     * path-based URL is rebuilt from the item's parent path and name, under the drive's own
     * {@code webUrl}, each segment percent-encoded exactly once so that it matches the encoding of
     * the path-based {@code webUrl} of the item's siblings. {@link DriveItem#getName()} is always the
     * raw name. {@code parentReference.path} is documented as percent-encoded, but Graph returns it
     * raw in practice (for example {@code /drive/root:/Test Folder}), so its segments are decoded
     * before being encoded.
     *
     * @param configMap The configuration map.
     * @param paramMap The data store parameters.
     * @param drive The drive that holds the item.
     * @param item The drive item.
     * @return The URL.
     */
    protected String getUrl(final Map<String, Object> configMap, final DataStoreParams paramMap, final Drive drive, final DriveItem item) {
        if (item.getWebUrl() == null) {
            return null;
        }
        if (!item.getWebUrl().contains("/_layouts/")) {
            return item.getWebUrl();
        }

        final String baseUrl = item.getWebUrl().substring(0, item.getWebUrl().indexOf("/_layouts/"));
        final List<String> pathList = new ArrayList<>();
        if (item.getParentReference() != null && item.getParentReference().getPath() != null) {
            final String[] values = item.getParentReference().getPath().split(":", 2);
            if (values.length == 2) {
                // Graph documents parentReference.path as percent-encoded but returns it raw
                // (for example "/drive/root:/Test Folder"), so accept either form: decode each
                // segment, then encode it once. Appending it unchanged left a raw space or
                // non-ASCII name in the URL, which include_pattern then failed to match.
                for (final String s : values[1].split("/")) {
                    pathList.add(encodeUrl(decodeUrl(s)));
                }
            }
        }
        pathList.add(encodeUrl(item.getName()));
        final String path = pathList.stream().filter(StringUtil::isNotBlank).collect(Collectors.joining("/"));
        // A site can hold several document libraries, so the library segment comes from the drive
        // itself. Its URL segment is fixed when the drive is created, while Drive.getName() is a
        // read-write display name that Graph localizes, so the drive's webUrl is preferred.
        final String driveUrl = drive != null ? drive.getWebUrl() : null;
        if (StringUtil.isNotBlank(driveUrl)) {
            return (driveUrl.endsWith("/") ? driveUrl.substring(0, driveUrl.length() - 1) : driveUrl) + "/" + path;
        }
        if (CRAWLER_TYPE_SHARED.equals(configMap.get(CURRENT_CRAWLER)) || CRAWLER_TYPE_GROUP.equals(configMap.get(CURRENT_CRAWLER))) {
            return baseUrl + "/Shared%20Documents/" + path;
        }
        if (CRAWLER_TYPE_DRIVE.equals(configMap.get(CURRENT_CRAWLER)) && drive != null) {
            return baseUrl + "/" + encodeUrl(drive.getName()) + "/" + path;
        }
        return baseUrl + "/Documents/" + path;
    }

    /**
     * Decodes a percent-encoded URL path segment. A {@code +} is kept as it is, and a segment that
     * is not valid percent-encoding, such as a raw name containing {@code %}, is returned unchanged.
     *
     * @param s The string to decode.
     * @return The decoded string.
     */
    protected String decodeUrl(final String s) {
        if (StringUtil.isEmpty(s)) {
            return s;
        }
        try {
            return URLDecoder.decode(s.replace("+", "%2B"), CoreLibConstants.UTF_8);
        } catch (final IllegalArgumentException | UnsupportedEncodingException e) {
            return s;
        }
    }

    /**
     * Encodes a URL string.
     *
     * @param s The string to encode.
     * @return The encoded string.
     */
    protected String encodeUrl(final String s) {
        if (StringUtil.isEmpty(s)) {
            return s;
        }
        try {
            return URLEncoder.encode(s, CoreLibConstants.UTF_8).replace("+", "%20");
        } catch (final UnsupportedEncodingException e) {
            // ignore
            return s;
        }
    }

    /**
     * Gets the contents of a drive item.
     *
     * @param client The Microsoft365Client.
     * @param driveId The drive ID.
     * @param item The drive item.
     * @param maxContentLength The maximum content length.
     * @param ignoreError true to ignore errors.
     * @return The contents of the drive item.
     */
    protected String getDriveItemContents(final Microsoft365Client client, final String driveId, final DriveItem item,
            final long maxContentLength, final boolean ignoreError) {
        // Only process real DriveItems with file content
        if (item.getFile() != null) {
            try (final InputStream in = Microsoft365Client.download(() -> client.getDriveContent(driveId, item.getId()))) {
                final ExtractData extractData = ComponentUtil.getExtractorFactory()
                        .builder(in, Collections.emptyMap())
                        .filename(item.getName())
                        .maxContentLength(maxContentLength)
                        .extractorName(extractorName)
                        .extract();

                return buildExtractedContent(extractData, item.getName());
            } catch (final ContentDownloadException e) {
                // empty content would replace the indexed one
                throw e;
            } catch (final Exception e) {
                if (!ignoreError && !ComponentUtil.getFessConfig().isCrawlerIgnoreContentException()) {
                    throw new DataStoreCrawlingException(item.getWebUrl(), "Failed to get contents: " + item.getName(), e);
                }
                if (logger.isDebugEnabled()) {
                    logger.warn("Failed to get contents: {}", item.getName(), e);
                } else {
                    logger.warn("Failed to get contents: {}. {}", item.getName(), e.getMessage());
                }
            }
        }
        return StringUtil.EMPTY;
    }

    /**
     * Builds the text to index from the extracted data, according to the crawler settings for the body and the metadata.
     *
     * @param extractData the data the extractor returned
     * @param fileName the name of the file, for the log
     * @return the content to index
     */
    protected String buildExtractedContent(final ExtractData extractData, final String fileName) {
        final FessConfig fessConfig = ComponentUtil.getFessConfig();

        String content = extractData.getContent();
        if (content == null) {
            content = StringUtil.EMPTY;
        }

        final StringBuilder contentMetaBuf = new StringBuilder(1000);
        extractData.getKeySet().stream().filter(key -> extractData.getValues(key) != null).forEach(key -> {
            if (fessConfig.isCrawlerMetadataContentIncluded(key)) {
                final String joinedValue = StringUtils.join(extractData.getValues(key), ' ');
                if (StringUtil.isNotBlank(joinedValue)) {
                    if (contentMetaBuf.length() > 0) {
                        contentMetaBuf.append(' ');
                    }
                    contentMetaBuf.append(joinedValue.trim());
                }
            }
        });

        final StringBuilder buf = new StringBuilder(content.length() + contentMetaBuf.length() + 100);

        if (fessConfig.isCrawlerDocumentFileAppendBodyContent()) {
            buf.append(content);
        }

        if (fessConfig.isCrawlerDocumentFileAppendMetaContent()) {
            if (buf.length() > 0 && contentMetaBuf.length() > 0) {
                buf.append(' ');
            }
            buf.append(contentMetaBuf);
        }

        if (StringUtil.isNotBlank(fileName) && fessConfig.isCrawlerDocumentAppendFilename()) {
            if (buf.length() > 0) {
                buf.append(' ');
            }
            buf.append(fileName);
        }

        return buf.toString().trim();
    }

    /**
     * Passes every item of a drive to {@code consumer}, folders before their contents. A listing which fails is
     * recorded as a failure URL and counted, and the other folders are still listed.
     *
     * @param dataConfig The data configuration.
     * @param client The Microsoft365Client.
     * @param drive The drive.
     * @param consumer The consumer to process each drive item.
     * @param listingFailureCount The number of failed listings, which fail the crawl.
     * @param required true if the data config names this drive, so that it may not be skipped.
     */
    protected void getDriveItemsInDrive(final DataConfig dataConfig, final Microsoft365Client client, final Drive drive,
            final Consumer<DriveItem> consumer, final AtomicInteger listingFailureCount, final boolean required) {
        final String driveUrl = StringUtil.isNotBlank(drive.getWebUrl()) ? drive.getWebUrl() : drive.getId();
        try {
            getDriveItemChildren(client, drive.getId(), consumer, null, (folder, e) -> {
                // a folder is never what was asked for, but a page which is missing always leaves a partial listing
                final String url = folder != null && StringUtil.isNotBlank(folder.getWebUrl()) ? folder.getWebUrl() : driveUrl;
                handleListingFailure(dataConfig, listingFailureCount, url, e, e instanceof NextPageException);
            });
        } catch (final Exception e) {
            // WARN for each drive: a failure which counts fails the crawl, and Fess reports that once at ERROR
            if (required || !isSkippableListingError(e)) {
                logger.warn("Failed to list the root of the drive - Drive: {}", drive.getId(), e);
            } else {
                logger.warn("Skipping a drive whose root cannot be listed - Drive: {}", drive.getId(), e);
            }
            handleListingFailure(dataConfig, listingFailureCount, driveUrl, e, required);
        }
    }

    /**
     * Gets the children of a drive item.
     *
     * @param client The Microsoft365Client.
     * @param driveId The drive ID.
     * @param consumer The consumer to process each drive item.
     * @param item The drive item, or {@code null} for the root of the drive.
     * @param onFailure Receives a folder (null for the root) whose listing failed, and why.
     * @throws RuntimeException if the first listing of the root fails
     */
    protected void getDriveItemChildren(final Microsoft365Client client, final String driveId, final Consumer<DriveItem> consumer,
            final DriveItem item, final BiConsumer<DriveItem, Exception> onFailure) {
        if (logger.isDebugEnabled()) {
            if (item != null) {
                logger.debug("Processing drive item - Name: {}, Type: {}, URL: {}", item.getName(),
                        item.getFolder() != null ? "folder" : "file", item.getWebUrl());
            } else {
                logger.debug("Processing root drive items for drive: {}", driveId);
            }
        }
        if (item != null) {
            consumer.accept(item);
            if (item.getFolder() == null) {
                return;
            }
        }
        DriveItemCollectionResponse response;
        try {
            response = client.getDriveItemPage(driveId, item != null ? item.getId() : null);
        } catch (final Exception e) {
            if (item == null) {
                // reported by getDriveItemsInDrive
                throw e;
            }
            logger.warn("Failed to access drive item - Drive: {}, Item: {}", driveId, item.getName(), e);
            onFailure.accept(item, e);
            return;
        }

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            response.getValue().forEach(child -> getDriveItemChildren(client, driveId, consumer, child, onFailure));

            // Check if there's a next page
            if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                // No more pages, exit loop
                break;
            }
            // Request the next page using a helper method in Microsoft365Client
            final String itemIdToUse = item != null ? item.getId() : "root";
            try {
                response = client.getDriveItemsByNextLink(driveId, itemIdToUse, response.getOdataNextLink());
                if (logger.isDebugEnabled()) {
                    logger.debug("Retrieved next page of drive items for drive: {}, item: {}", driveId, itemIdToUse);
                }
            } catch (final NextPageException e) {
                logger.warn("Failed to get next page of drive items for drive: {}, item: {}", driveId, itemIdToUse, e);
                onFailure.accept(item, e);
                break;
            }
        }
    }

    /**
     * Sets the name of the extractor to use for file content.
     *
     * @param extractorName The name of the extractor.
     */
    public void setExtractorName(final String extractorName) {
        this.extractorName = extractorName;
    }

}
