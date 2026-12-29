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

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.CoreLibConstants;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.core.stream.StreamUtil;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.ms365.ContentDownloadException;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreCrawlingException;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.util.ComponentUtil;

import com.azure.core.credential.TokenCredential;
import com.azure.core.http.HttpClient;
import com.azure.core.http.ProxyOptions;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.identity.ClientSecretCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.UsernamePasswordCredential;
import com.azure.identity.UsernamePasswordCredentialBuilder;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.microsoft.graph.core.authentication.AzureIdentityAuthenticationProvider;
import com.microsoft.graph.core.requests.GraphClientFactory;
import com.microsoft.graph.models.BaseCollectionPaginationCountResponse;
import com.microsoft.graph.models.BaseSitePage;
import com.microsoft.graph.models.Channel;
import com.microsoft.graph.models.ChannelCollectionResponse;
import com.microsoft.graph.models.ChatMessage;
import com.microsoft.graph.models.ChatMessageAttachment;
import com.microsoft.graph.models.ChatMessageCollectionResponse;
import com.microsoft.graph.models.ColumnDefinition;
import com.microsoft.graph.models.ColumnDefinitionCollectionResponse;
import com.microsoft.graph.models.ConversationMember;
import com.microsoft.graph.models.ConversationMemberCollectionResponse;
import com.microsoft.graph.models.Drive;
import com.microsoft.graph.models.DriveCollectionResponse;
import com.microsoft.graph.models.DriveItem;
import com.microsoft.graph.models.DriveItemCollectionResponse;
import com.microsoft.graph.models.ExtractSensitivityLabelsResult;
import com.microsoft.graph.models.Group;
import com.microsoft.graph.models.GroupCollectionResponse;
import com.microsoft.graph.models.ListCollectionResponse;
import com.microsoft.graph.models.ListItem;
import com.microsoft.graph.models.ListItemCollectionResponse;
import com.microsoft.graph.models.MailFolder;
import com.microsoft.graph.models.Message;
import com.microsoft.graph.models.MessageCollectionResponse;
import com.microsoft.graph.models.NotebookCollectionResponse;
import com.microsoft.graph.models.OnenotePage;
import com.microsoft.graph.models.OnenotePageCollectionResponse;
import com.microsoft.graph.models.OnenoteSection;
import com.microsoft.graph.models.OnenoteSectionCollectionResponse;
import com.microsoft.graph.models.PermissionCollectionResponse;
import com.microsoft.graph.models.SectionGroup;
import com.microsoft.graph.models.SectionGroupCollectionResponse;
import com.microsoft.graph.models.SensitivityLabel;
import com.microsoft.graph.models.SensitivityLabelAssignment;
import com.microsoft.graph.models.SensitivityLabelCollectionResponse;
import com.microsoft.graph.models.odataerrors.ODataError;
import com.microsoft.graph.models.Site;
import com.microsoft.graph.models.SiteCollectionResponse;
import com.microsoft.graph.models.SitePageCollectionResponse;
import com.microsoft.graph.models.TeamCollectionResponse;
import com.microsoft.graph.models.User;
import com.microsoft.graph.models.UserCollectionResponse;
import com.microsoft.graph.serviceclient.GraphServiceClient;
import com.microsoft.kiota.ApiException;
import com.microsoft.kiota.RequestHeaders;
import com.microsoft.kiota.RequestInformation;
import com.microsoft.kiota.RequestOption;
import com.microsoft.kiota.ResponseHeaders;
import com.microsoft.kiota.http.middleware.options.RetryHandlerOption;
import com.microsoft.kiota.serialization.Parsable;
import com.microsoft.kiota.serialization.ParsableFactory;
import com.microsoft.kiota.serialization.ParseNode;
import com.microsoft.kiota.serialization.SerializationWriter;

import okhttp3.Authenticator;
import okhttp3.Credentials;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.Route;

/**
 * This class provides a client for accessing Microsoft Microsoft 365 services using the Microsoft Graph API.
 * It handles authentication, and provides methods for interacting with services like OneDrive, OneNote, and Teams.
 * This client is designed to be used within the Fess data store framework.
 */
public class Microsoft365Client implements Closeable {

    private static final Logger logger = LogManager.getLogger(Microsoft365Client.class);

    /** The parameter name for the Azure AD tenant ID. */
    protected static final String TENANT_PARAM = "tenant";
    /** The parameter name for the Azure AD client ID. */
    protected static final String CLIENT_ID_PARAM = "client_id";
    /** The parameter name for the Azure AD client secret. */
    protected static final String CLIENT_SECRET_PARAM = "client_secret";
    /**
     * The parameter name for the delegated user's principal name. Enables delegated authentication
     * when set with {@link #PASSWORD_PARAM}. Public because the data stores name it in the advice
     * they give when Graph refuses an app-only token.
     */
    public static final String USERNAME_PARAM = "username";
    /**
     * The parameter name for the delegated user's password. Enables delegated authentication when
     * set with {@link #USERNAME_PARAM}. Public for the same reason as {@link #USERNAME_PARAM}.
     */
    public static final String PASSWORD_PARAM = "password";
    /** The parameter name for the access (call) timeout, in seconds. 0 keeps the library default. */
    protected static final String ACCESS_TIMEOUT = "access_timeout";
    /** The parameter name for the connect timeout, in seconds. 0 keeps the library default. */
    protected static final String CONNECT_TIMEOUT = "connect_timeout";
    /** The parameter name for the read timeout, in seconds. 0 keeps the library default. */
    protected static final String READ_TIMEOUT = "read_timeout";
    /** The parameter name for the maximum number of retries. */
    protected static final String MAX_RETRY_COUNT = "max_retry_count";
    /** The parameter name for the delay between retries, in seconds. */
    protected static final String RETRY_INTERVAL = "retry_interval";
    /** The parameter name for the refresh token interval. */
    protected static final String REFRESH_TOKEN_INTERVAL = "refresh_token_interval";
    /** The parameter name for the cache size. */
    protected static final String CACHE_SIZE = "cache_size";
    /** The parameter name for the maximum content length. */
    protected static final String MAX_CONTENT_LENGTH = "max_content_length";
    /** The parameter name for the proxy host. */
    protected static final String PROXY_HOST_PARAM = "proxy_host";
    /** The parameter name for the proxy port. */
    protected static final String PROXY_PORT_PARAM = "proxy_port";
    /** The parameter name for the proxy username. */
    protected static final String PROXY_USERNAME_PARAM = "proxy_username";
    /** The parameter name for the proxy password. */
    protected static final String PROXY_PASSWORD_PARAM = "proxy_password";
    /** The parameter name for additional tenants this credential may acquire tokens for. */
    protected static final String ADDITIONALLY_ALLOWED_TENANTS = "additionally_allowed_tenants";

    /** Error code for an invalid authentication token. */
    protected static final String INVALID_AUTHENTICATION_TOKEN = "InvalidAuthenticationToken";

    /** Default cache size for user type, group ID, UPN, and group name caches. */
    protected static final int DEFAULT_CACHE_SIZE = 10000;

    /**
     * The largest whole-second timeout OkHttp's {@code OkHttpClient.Builder} will accept.
     * {@code checkDuration} requires the value in milliseconds to fit in an {@code int}, so
     * {@code Integer.MAX_VALUE / 1000} seconds is the true ceiling; anything past it throws
     * {@code IllegalArgumentException: timeout too large} from the constructor.
     */
    protected static final long MAX_TIMEOUT_SECONDS = Integer.MAX_VALUE / 1000L;

    /** The Microsoft Graph service client. */
    protected GraphServiceClient client;
    /**
     * The token authentication provider backing the Graph client. Deliberately
     * {@code com.microsoft.graph.core.authentication.AzureIdentityAuthenticationProvider}, not
     * kiota's own class of the same simple name: passed a null/empty allowed-hosts array, the
     * Graph one installs the six Graph national-cloud hosts on its {@code AllowedHostsValidator},
     * while kiota's leaves the validator's host set empty -- which makes it accept every host,
     * including a non-Graph host named by a server-supplied {@code @odata.nextLink}.
     */
    protected AzureIdentityAuthenticationProvider authProvider;
    /** The OkHttp client backing the Graph client. Owned by this instance and released in {@link #close()}. */
    protected OkHttpClient httpClient;
    /**
     * The Azure AD credential backing the Graph client: a {@link ClientSecretCredential} for
     * app-only authentication, or a {@link UsernamePasswordCredential} for delegated
     * authentication. Held as a field -- rather than only a constructor-local variable -- so a
     * test can reach {@code credential}'s private {@code identityClient} field by reflection and
     * assert that {@link #getAdditionallyAllowedTenants(DataStoreParams)}'s result actually
     * reached the builder's {@code additionallyAllowedTenants(String...)}, not merely computed
     * and discarded.
     */
    protected TokenCredential credential;
    /**
     * Whether {@link #credential} is a delegated (app+user) credential rather than an app-only
     * one. The Microsoft Graph OneNote API stopped accepting app-only tokens on 2025-03-31, so
     * {@code OneNoteDataStore} needs to tell the two apart to explain a 401 rather than merely
     * report it.
     */
    protected boolean delegatedAuth;
    /** The data store parameters. */
    protected DataStoreParams params;
    /** A cache for user types. */
    protected LoadingCache<String, UserType> userTypeCache;
    /** A cache for group IDs. */
    protected LoadingCache<String, String[]> groupIdCache;
    /** Cache of group object ID to group name. Empty means "looked up, not resolvable". */
    protected LoadingCache<String, Optional<String>> groupNameCache;
    /** Cache of user object ID to UPN. Empty means "looked up, not resolvable". */
    protected LoadingCache<String, Optional<String>> upnCache;
    /**
     * The tenant's sensitivity labels keyed by lower-cased label ID, loaded on first use.
     * {@code null} until loaded; empty when the application may not read them.
     */
    protected volatile Map<String, SensitivityLabelEntry> sensitivityLabelCatalog;
    /** Guards the one-time load of {@link #sensitivityLabelCatalog}. */
    protected final Object sensitivityLabelCatalogLock = new Object();

    /** The listings which could not be read and were left out. */
    private final List<ListingFailure> listingFailures = Collections.synchronizedList(new ArrayList<>());

    /**
     * A listing which could not be read.
     *
     * @param url what names the listing in the failure URL list
     * @param cause why it could not be read
     */
    public record ListingFailure(String url, Exception cause) {
    }

    /** The maximum content length for extracted text. */
    protected int maxContentLength = -1;

    /**
     * Constructs a new Microsoft365Client with the specified data store parameters.
     *
     * @param params The data store parameters for configuration.
     */
    public Microsoft365Client(final DataStoreParams params) {
        this.params = params;

        final String tenant = params.getAsString(TENANT_PARAM, StringUtil.EMPTY);
        final String clientId = params.getAsString(CLIENT_ID_PARAM, StringUtil.EMPTY);
        final String clientSecret = params.getAsString(CLIENT_SECRET_PARAM, StringUtil.EMPTY);
        final String username = params.getAsString(USERNAME_PARAM, StringUtil.EMPTY);
        final String password = params.getAsString(PASSWORD_PARAM, StringUtil.EMPTY);
        // Half a delegated credential is a typo, not a request for app-only: falling back to the
        // client secret here would silently crawl with the wrong identity -- and, for OneNote,
        // with an identity Microsoft no longer accepts at all.
        if (username.isEmpty() != password.isEmpty()) {
            throw new DataStoreException(
                    "parameter '" + USERNAME_PARAM + "' and '" + PASSWORD_PARAM + "' must be set together to use delegated authentication");
        }
        delegatedAuth = !username.isEmpty();
        if (tenant.isEmpty() || clientId.isEmpty() || (!delegatedAuth && clientSecret.isEmpty())) {
            throw new DataStoreException("parameter '" + //
                    TENANT_PARAM + "', '" + //
                    CLIENT_ID_PARAM + "', '" + //
                    CLIENT_SECRET_PARAM + "' is required, or '" + //
                    TENANT_PARAM + "', '" + //
                    CLIENT_ID_PARAM + "', '" + //
                    USERNAME_PARAM + "', '" + //
                    PASSWORD_PARAM + "' for delegated authentication");
        }
        try {
            maxContentLength = Integer.parseInt(params.getAsString(MAX_CONTENT_LENGTH, Integer.toString(maxContentLength)));
        } catch (final NumberFormatException e) {
            logger.warn("Failed to parse {}.", params.getAsString(MAX_CONTENT_LENGTH), e);
        }

        // Proxy settings
        final String proxyHost = params.getAsString(PROXY_HOST_PARAM, StringUtil.EMPTY);
        final String proxyPortStr = params.getAsString(PROXY_PORT_PARAM, StringUtil.EMPTY);
        final String proxyUsername = params.getAsString(PROXY_USERNAME_PARAM, StringUtil.EMPTY);
        final String proxyPassword = params.getAsString(PROXY_PASSWORD_PARAM, StringUtil.EMPTY);

        try {
            final List<String> allowedTenants = getAdditionallyAllowedTenants(params);
            final String[] allowedTenantArray = allowedTenants.toArray(new String[allowedTenants.size()]);

            // Proxy for Azure AD token acquisition. Built once and handed to whichever credential
            // builder is used below; null when no proxy is configured.
            HttpClient authHttpClient = null;
            if (!proxyHost.isEmpty() && !proxyPortStr.isEmpty()) {
                final int proxyPort = Integer.parseInt(proxyPortStr);
                final InetSocketAddress proxyAddress = new InetSocketAddress(proxyHost, proxyPort);
                final ProxyOptions proxyOptions = new ProxyOptions(ProxyOptions.Type.HTTP, proxyAddress);
                if (!proxyUsername.isEmpty() && !proxyPassword.isEmpty()) {
                    proxyOptions.setCredentials(proxyUsername, proxyPassword);
                }
                authHttpClient = new NettyAsyncHttpClientBuilder().proxy(proxyOptions).build();
                logger.info("Proxy configured for Azure Identity: {}:{}", proxyHost, proxyPort);
            }

            if (delegatedAuth) {
                // Delegated (app+user) authentication. Required by the Microsoft Graph OneNote
                // API, which stopped accepting app-only tokens on 2025-03-31. This is the
                // resource-owner-password-credentials flow, so the app registration must have
                // public client flows enabled and the account must not be subject to MFA.
                final UsernamePasswordCredentialBuilder credentialBuilder =
                        new UsernamePasswordCredentialBuilder().clientId(clientId).tenantId(tenant).username(username).password(password);
                if (allowedTenantArray.length > 0) {
                    credentialBuilder.additionallyAllowedTenants(allowedTenantArray);
                }
                if (authHttpClient != null) {
                    credentialBuilder.httpClient(authHttpClient);
                }
                credential = credentialBuilder.build();
            } else {
                final ClientSecretCredentialBuilder credentialBuilder =
                        new ClientSecretCredentialBuilder().clientId(clientId).clientSecret(clientSecret).tenantId(tenant);
                if (allowedTenantArray.length > 0) {
                    credentialBuilder.additionallyAllowedTenants(allowedTenantArray);
                }
                if (authHttpClient != null) {
                    credentialBuilder.httpClient(authHttpClient);
                }
                credential = credentialBuilder.build();
            }

            // Initialize GraphServiceClient
            // GraphServiceClient.getGraphClientOptions() (public, static) is included as a
            // RequestOption so the SdkVersion telemetry header carries the client library
            // version (graph-java/<version>), same as GraphServiceClient(TokenCredential, ...)
            // builds internally. Without it, GraphClientFactory falls back to a bare
            // GraphClientOption, and the header loses the version suffix -- e.g.
            // "graph-java, graph-java-core/3.6.6" instead of "graph-java/6.67.0, ...". No
            // functional effect; this only restores what Microsoft-side telemetry sees.
            final OkHttpClient.Builder okHttpBuilder = GraphClientFactory
                    .create(new RequestOption[] { newRetryHandlerOption(params), GraphServiceClient.getGraphClientOptions() });
            applyTimeouts(okHttpBuilder, params);
            if (!proxyHost.isEmpty() && !proxyPortStr.isEmpty()) {
                final int proxyPort = Integer.parseInt(proxyPortStr);
                final InetSocketAddress proxyAddress = new InetSocketAddress(proxyHost, proxyPort);
                okHttpBuilder.proxy(new Proxy(Proxy.Type.HTTP, proxyAddress));
                if (!proxyUsername.isEmpty() && !proxyPassword.isEmpty()) {
                    final String proxyUser = proxyUsername;
                    final String proxyPass = proxyPassword;
                    okHttpBuilder.proxyAuthenticator(new Authenticator() {
                        @Override
                        public Request authenticate(final Route route, final Response response) throws IOException {
                            final String credential = Credentials.basic(proxyUser, proxyPass);
                            return response.request().newBuilder().header("Proxy-Authorization", credential).build();
                        }
                    });
                }
                logger.info("Proxy configured for Graph client: {}:{}", proxyHost, proxyPort);
            }

            httpClient = okHttpBuilder.build();
            // Fixed to the global cloud rather than left empty (base commit's no-proxy path
            // passed no scopes, so kiota derived "scheme://host/.default" per request). Inert
            // today, since the base URL below is always the global cloud and that derivation
            // produces this exact string -- it would only diverge if a response's
            // @odata.nextLink ever pointed at a national-cloud host.
            final String[] scopes = new String[] { "https://graph.microsoft.com/.default" };
            authProvider = new AzureIdentityAuthenticationProvider(credential, null, scopes);
            client = new GraphServiceClient(authProvider, httpClient);
        } catch (final NumberFormatException e) {
            throw new DataStoreException("Invalid proxy port: " + proxyPortStr, e);
        } catch (final Exception e) {
            throw new DataStoreException("Failed to create a client.", e);
        }

        userTypeCache = CacheBuilder.newBuilder().maximumSize(getCacheSize(params)).build(new CacheLoader<String, UserType>() {
            @Override
            public UserType load(final String key) {
                try {
                    getUser(key, Collections.emptyList());
                    return UserType.USER;
                } catch (final ApiException e) {
                    if (e.getResponseStatusCode() == 404) {
                        return UserType.GROUP;
                    }
                    logger.warn("Failed to detect an user type.", e);
                } catch (final Exception e) {
                    logger.warn("Failed to get an user.", e);
                }
                return UserType.UNKNOWN;
            }
        });

        groupIdCache = CacheBuilder.newBuilder().maximumSize(getCacheSize(params)).build(new CacheLoader<String, String[]>() {
            @Override
            public String[] load(final String email) {
                final List<String> idList = new ArrayList<>();
                getGroups(Collections.emptyList(), g -> {
                    if (email.equals(g.getMail())) {
                        idList.add(g.getId());
                    }
                });
                return idList.toArray(new String[idList.size()]);
            }
        });

        upnCache = CacheBuilder.newBuilder().maximumSize(getCacheSize(params)).build(new CacheLoader<String, Optional<String>>() {
            @Override
            public Optional<String> load(final String objectId) {
                return Optional.ofNullable(doResolveUserPrincipalName(objectId));
            }
        });

        groupNameCache = CacheBuilder.newBuilder().maximumSize(getCacheSize(params)).build(new CacheLoader<String, Optional<String>>() {
            @Override
            public Optional<String> load(final String objectId) {
                return Optional.ofNullable(doResolveGroupName(objectId));
            }
        });

    }

    /**
     * Returns the configured cache size, falling back to {@link #DEFAULT_CACHE_SIZE} when the
     * value is absent or not a number. A malformed value must not prevent the client from being
     * constructed: the caches are an optimisation, not a correctness requirement.
     *
     * @param params The data store parameters.
     * @return the cache size to use.
     */
    protected static int getCacheSize(final DataStoreParams params) {
        final String value = params.getAsString(CACHE_SIZE, String.valueOf(DEFAULT_CACHE_SIZE));
        try {
            final int size = Integer.parseInt(value);
            if (size < 0) {
                logger.warn("{}={} must not be negative. Using {}.", CACHE_SIZE, value, DEFAULT_CACHE_SIZE);
                return DEFAULT_CACHE_SIZE;
            }
            return size;
        } catch (final NumberFormatException e) {
            logger.warn("Failed to parse {}={}. Using {}.", CACHE_SIZE, value, DEFAULT_CACHE_SIZE, e);
            return DEFAULT_CACHE_SIZE;
        }
    }

    /**
     * Parses a whole-second parameter, returning {@code defaultValue} when it is absent, blank or
     * not a number. A malformed value must not prevent the client from being constructed.
     *
     * @param params The data store parameters.
     * @param key The parameter name.
     * @param defaultValue The value to use when the parameter is absent or malformed.
     * @return the parsed value, or defaultValue.
     */
    protected static long getLongParam(final DataStoreParams params, final String key, final long defaultValue) {
        final String value = params.getAsString(key, StringUtil.EMPTY);
        if (StringUtil.isBlank(value)) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (final NumberFormatException e) {
            logger.warn("Failed to parse {}={}. Using {}.", key, value, defaultValue, e);
            return defaultValue;
        }
    }

    /**
     * Builds the retry configuration for the Graph client. Only the retry count and the delay are
     * configurable; which responses are retried stays on the library's default predicate.
     *
     * @param params The data store parameters.
     * @return the retry handler option to install on the client.
     */
    protected static RetryHandlerOption newRetryHandlerOption(final DataStoreParams params) {
        long maxRetries = getLongParam(params, MAX_RETRY_COUNT, RetryHandlerOption.DEFAULT_MAX_RETRIES);
        if (maxRetries > RetryHandlerOption.MAX_RETRIES) {
            logger.warn("{}={} exceeds the maximum supported by the Graph client. Using {}.", MAX_RETRY_COUNT, maxRetries,
                    RetryHandlerOption.MAX_RETRIES);
            maxRetries = RetryHandlerOption.MAX_RETRIES;
        }
        if (maxRetries < 0) {
            logger.warn("{}={} is negative. Using 0.", MAX_RETRY_COUNT, maxRetries);
            maxRetries = 0;
        }
        long delay = getLongParam(params, RETRY_INTERVAL, RetryHandlerOption.DEFAULT_DELAY);
        if (delay > RetryHandlerOption.MAX_DELAY) {
            logger.warn("{}={} exceeds the maximum supported by the Graph client. Using {}.", RETRY_INTERVAL, delay,
                    RetryHandlerOption.MAX_DELAY);
            delay = RetryHandlerOption.MAX_DELAY;
        }
        if (delay < 0) {
            logger.warn("{}={} is negative. Using 0.", RETRY_INTERVAL, delay);
            delay = 0;
        }
        return new RetryHandlerOption(RetryHandlerOption.DEFAULT_SHOULD_RETRY, (int) maxRetries, delay);
    }

    /**
     * Applies the configured timeouts to the HTTP client builder. A value of 0 leaves the
     * library's own default in place.
     *
     * @param builder The OkHttp client builder.
     * @param params The data store parameters.
     */
    protected static void applyTimeouts(final OkHttpClient.Builder builder, final DataStoreParams params) {
        final long connectTimeout = clampTimeoutSeconds(CONNECT_TIMEOUT, getLongParam(params, CONNECT_TIMEOUT, 0L));
        if (connectTimeout > 0) {
            builder.connectTimeout(connectTimeout, TimeUnit.SECONDS);
        }
        final long readTimeout = clampTimeoutSeconds(READ_TIMEOUT, getLongParam(params, READ_TIMEOUT, 0L));
        if (readTimeout > 0) {
            builder.readTimeout(readTimeout, TimeUnit.SECONDS);
        }
        final long accessTimeout = clampTimeoutSeconds(ACCESS_TIMEOUT, getLongParam(params, ACCESS_TIMEOUT, 0L));
        if (accessTimeout > 0) {
            builder.callTimeout(accessTimeout, TimeUnit.SECONDS);
        }
    }

    /**
     * Clamps a whole-second timeout to {@link #MAX_TIMEOUT_SECONDS}, warning when it does, and
     * resets a negative value to {@code 0} (leave the library default in place), also warning.
     * An out-of-range value must not prevent the client from being constructed: OkHttp's
     * {@code Builder} throws {@code IllegalArgumentException} for anything larger, and that
     * exception is not a {@link NumberFormatException}, so left unclamped it would abort
     * construction from the generic catch below instead of falling back like a malformed value.
     * A negative value would otherwise be silently accepted here -- {@code applyTimeouts}'s
     * {@code > 0} guard already keeps it from being applied, but without a warning an operator
     * who wrote e.g. {@code access_timeout=-1} meaning "no timeout" has no way to learn the
     * 100-second default was kept instead.
     *
     * @param key The parameter name, for the warning message.
     * @param value The parsed timeout, in seconds.
     * @return value, or {@link #MAX_TIMEOUT_SECONDS} if value exceeds it, or {@code 0} if value is negative.
     */
    protected static long clampTimeoutSeconds(final String key, final long value) {
        if (value > MAX_TIMEOUT_SECONDS) {
            logger.warn("{}={} exceeds the maximum timeout OkHttp accepts. Using {}.", key, value, MAX_TIMEOUT_SECONDS);
            return MAX_TIMEOUT_SECONDS;
        }
        if (value < 0) {
            logger.warn("{}={} is negative. The default is kept.", key, value);
            return 0L;
        }
        return value;
    }

    /**
     * Returns the additional tenants this credential may acquire tokens for. Empty by default:
     * the plugin only ever requests tokens for the configured tenant, so a credential that will
     * mint tokens for any tenant it is asked about grants more than the crawl needs. Set
     * {@code additionally_allowed_tenants=*} to restore the previous behaviour.
     *
     * @param params The data store parameters.
     * @return the configured tenant list, possibly empty; never null.
     */
    protected static List<String> getAdditionallyAllowedTenants(final DataStoreParams params) {
        final List<String> tenants = new ArrayList<>();
        StreamUtil.split(params.getAsString(ADDITIONALLY_ALLOWED_TENANTS, StringUtil.EMPTY), ",")
                .of(stream -> stream.map(String::trim).filter(StringUtil::isNotBlank).forEach(tenants::add));
        return tenants;
    }

    @Override
    public void close() {
        userTypeCache.invalidateAll();
        groupIdCache.invalidateAll();
        upnCache.invalidateAll();
        groupNameCache.invalidateAll();
        sensitivityLabelCatalog = null;
        if (httpClient != null) {
            // OkHttp's documented shutdown. The leak this plugin actually had is the pooled
            // keep-alive sockets evicted below: kiota's OkHttpRequestAdapter calls Call#execute,
            // never Call#enqueue, so the dispatcher's executor is created lazily and never used
            // by request processing -- shutting it down here is a no-op today, kept only because
            // it is correct and harmless if kiota (or a future transport) ever goes async.
            httpClient.dispatcher().executorService().shutdown();
            httpClient.connectionPool().evictAll();
        }
    }

    /**
     * An enumeration of user types in Microsoft 365.
     */
    public enum UserType {
        /** Represents a regular user. */
        USER,
        /** Represents a group. */
        GROUP,
        /** Represents an unknown user type. */
        UNKNOWN;
    }

    /**
     * Retrieves the type of a user (user, group, or unknown) by their ID.
     *
     * @param id The ID of the user or group.
     * @return The UserType of the specified ID.
     */
    public UserType getUserType(final String id) {
        if (StringUtil.isBlank(id)) {
            if (logger.isDebugEnabled()) {
                logger.debug("User ID is blank, returning UNKNOWN type");
            }
            return UserType.UNKNOWN;
        }
        try {
            final UserType userType = userTypeCache.get(id);
            if (logger.isDebugEnabled()) {
                logger.debug("Retrieved user type - ID: {}, Type: {}", id, userType);
            }
            return userType;
        } catch (final ExecutionException e) {
            logger.warn("Failed to get user type for ID: {}", id, e);
            return UserType.UNKNOWN;
        }
    }

    /**
     * Retrieves the content of a drive item as an InputStream.
     *
     * @param driveId The ID of the drive.
     * @param itemId The ID of the drive item.
     * @return An InputStream containing the content of the drive item.
     */
    public InputStream getDriveContent(final String driveId, final String itemId) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting drive content - Drive ID: {}, Item ID: {}", driveId, itemId);
        }
        try {
            final InputStream content = client.drives().byDriveId(driveId).items().byDriveItemId(itemId).content().get();
            if (logger.isDebugEnabled()) {
                logger.debug("Successfully retrieved drive content for Drive ID: {}, Item ID: {}", driveId, itemId);
            }
            return content;
        } catch (final Exception e) {
            logger.error("Failed to get drive content - Drive ID: {}, Item ID: {}", driveId, itemId, e);
            throw e;
        }
    }

    /**
     * Reads all the content returned by {@code request} into a temporary file before it is used, so that a
     * failed download is not taken for content whose text cannot be extracted.
     *
     * @param request the Graph request which returns the content
     * @return the downloaded content; closing the stream deletes the temporary file
     * @throws ContentDownloadException if the content could not be downloaded
     */
    public static InputStream download(final Supplier<InputStream> request) {
        File file = null;
        boolean downloaded = false;
        try {
            file = File.createTempFile("fess-ds-ms365-", ".tmp");
            try (InputStream in = request.get()) {
                if (in != null) {
                    Files.copy(in, file.toPath(), StandardCopyOption.REPLACE_EXISTING);
                }
            }
            final InputStream content = Files.newInputStream(file.toPath(), StandardOpenOption.DELETE_ON_CLOSE);
            downloaded = true;
            return content;
        } catch (final Exception e) {
            throw new ContentDownloadException(e);
        } finally {
            if (!downloaded && file != null) {
                file.delete();
            }
        }
    }

    /**
     * Whether a failed request may succeed later. A 4xx answer such as 404 (deleted) or 403 (not shared with
     * this account) is not such a failure, except for 401, 408 and 429.
     *
     * @param e why the request failed
     * @return true if the request may succeed later
     */
    public static boolean isTransientFailure(final Throwable e) {
        if (e instanceof final ApiException apiException) {
            final int status = apiException.getResponseStatusCode();
            return status < 400 || status >= 500 || status == 401 || status == 408 || status == 429;
        }
        return true;
    }

    /**
     * Throws {@code e} when it is a download which failed for now. Content which is not there for this account
     * at all is left to the caller, which indexes the document without it.
     */
    private static void rethrowTransientDownloadFailure(final Exception e) {
        if (e instanceof final ContentDownloadException downloadException && isTransientFailure(downloadException.getCause())) {
            throw downloadException;
        }
    }

    /**
     * Gets the listings which {@link #getSites(Consumer)} and {@link #getTeams(List, Consumer)} left out because they
     * could not be read. The caller has to report them.
     *
     * @return the failed listings
     */
    public List<ListingFailure> getListingFailures() {
        return List.copyOf(listingFailures);
    }

    private static <R> R nextPage(final Supplier<R> request) {
        try {
            return request.get();
        } catch (final RuntimeException e) {
            throw new NextPageException(e);
        }
    }

    /**
     * Retrieves the permissions for a drive item.
     *
     * @param driveId The ID of the drive.
     * @param itemId The ID of the drive item.
     * @return A PermissionCollectionResponse containing the permissions.
     */
    public PermissionCollectionResponse getDrivePermissions(final String driveId, final String itemId) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting drive permissions - Drive ID: {}, Item ID: {}", driveId, itemId);
        }
        final PermissionCollectionResponse response = client.drives().byDriveId(driveId).items().byDriveItemId(itemId).permissions().get();
        if (logger.isDebugEnabled()) {
            logger.debug("Retrieved {} drive permissions for Drive ID: {}, Item ID: {}",
                    response.getValue() != null ? response.getValue().size() : 0, driveId, itemId);
        }
        return response;
    }

    /**
     * Reads the sensitivity labels assigned to a drive item.
     *
     * <p>Calls {@code POST /drives/{drive-id}/items/{item-id}/extractSensitivityLabels}. Microsoft
     * documents that the call re-extracts the label from the file when SharePoint's copy of it is
     * stale, and updates the item's metadata to match.</p>
     *
     * <p>The SDK expects {@code labels} at the top level of the response, while Microsoft's
     * reference shows it wrapped in {@code value}, so both shapes are accepted. A response with
     * neither is an error, not an unlabeled file: reading it as unlabeled would bypass every rule
     * configured for the file's label.</p>
     *
     * @param driveId The ID of the drive.
     * @param itemId The ID of the drive item.
     * @return the label assignments, empty for an unlabeled file
     * @throws IllegalStateException if the response carries no {@code labels} property
     */
    public List<SensitivityLabelAssignment> extractSensitivityLabels(final String driveId, final String itemId) {
        if (logger.isDebugEnabled()) {
            logger.debug("Extracting sensitivity labels - Drive ID: {}, Item ID: {}", driveId, itemId);
        }
        final RequestInformation requestInfo =
                client.drives().byDriveId(driveId).items().byDriveItemId(itemId).extractSensitivityLabels().toPostRequestInformation();
        final HashMap<String, ParsableFactory<? extends Parsable>> errorMapping = new HashMap<>();
        errorMapping.put("XXX", ODataError::createFromDiscriminatorValue);
        final ExtractSensitivityLabelsEnvelope envelope =
                client.getRequestAdapter().send(requestInfo, errorMapping, parseNode -> new ExtractSensitivityLabelsEnvelope());
        final List<SensitivityLabelAssignment> labels = envelope != null ? envelope.getLabels() : null;
        if (labels == null) {
            throw new IllegalStateException(
                    "The extractSensitivityLabels response for Drive ID: " + driveId + ", Item ID: " + itemId + " has no labels.");
        }
        if (logger.isDebugEnabled()) {
            logger.debug("Extracted {} sensitivity labels for Drive ID: {}, Item ID: {}", labels.size(), driveId, itemId);
        }
        return labels;
    }

    /**
     * Returns the definition of a sensitivity label, and of its parent when it is a sublabel.
     *
     * <p>The tenant's labels are loaded once, on first use, and kept until {@link #close()}.</p>
     *
     * @param labelId The label ID.
     * @return the label definition, or {@code null} when it cannot be read: the label is not one
     *         of the tenant's labels, the application lacks the permission to read label
     *         definitions, or loading them failed transiently. Only a transient failure is retried
     *         on the next call.
     */
    public SensitivityLabelEntry getSensitivityLabel(final String labelId) {
        if (StringUtil.isBlank(labelId)) {
            return null;
        }
        final Map<String, SensitivityLabelEntry> catalog = getSensitivityLabelCatalog();
        return catalog != null ? catalog.get(labelId.toLowerCase(Locale.ROOT)) : null;
    }

    /**
     * Returns the tenant's sensitivity labels, loading them on first use.
     *
     * @return the labels keyed by lower-cased ID; empty when they cannot be read, for example without the
     *         permission or in a cloud that does not offer the endpoint; {@code null} when loading failed
     *         transiently (408, 429, 5xx or a non-HTTP error), so the next call tries again
     */
    protected Map<String, SensitivityLabelEntry> getSensitivityLabelCatalog() {
        final Map<String, SensitivityLabelEntry> loaded = sensitivityLabelCatalog;
        if (loaded != null) {
            return loaded;
        }
        synchronized (sensitivityLabelCatalogLock) {
            if (sensitivityLabelCatalog != null) {
                return sensitivityLabelCatalog;
            }
            try {
                sensitivityLabelCatalog = loadSensitivityLabelCatalog();
            } catch (final ApiException e) {
                final int status = e.getResponseStatusCode();
                if (status < 400 || status >= 500 || status == 408 || status == 429) {
                    logger.warn("Failed to load sensitivity label definitions (status={})", status, e);
                    return null;
                }
                // Any other client error will not go away within the crawl - a missing permission,
                // or a cloud that does not offer the endpoint - so it is not retried for each file.
                logger.warn(
                        "Cannot read sensitivity label definitions (status={}). Grant the SensitivityLabel.Read application "
                                + "permission to match labels by name or parent label and to detect labels that apply encryption.",
                        status, e);
                sensitivityLabelCatalog = Collections.emptyMap();
            } catch (final Exception e) {
                logger.warn("Failed to load sensitivity label definitions", e);
                return null;
            }
            return sensitivityLabelCatalog;
        }
    }

    /**
     * Loads the tenant's sensitivity labels from
     * {@code GET /security/dataSecurityAndGovernance/sensitivityLabels} and the sublabels of each
     * from {@code GET /security/dataSecurityAndGovernance/sensitivityLabels/{id}/sublabels}.
     *
     * <p>A file carries the ID of the sublabel it was labeled with, never that of its parent, so
     * the parent of each sublabel is recorded too. A sublabel list that cannot be read is logged
     * and left out: its sublabels then have no definition, which the label policy treats as a
     * failure rather than as a match.</p>
     *
     * @return the labels keyed by lower-cased ID
     */
    protected Map<String, SensitivityLabelEntry> loadSensitivityLabelCatalog() {
        final String[] select = { "id", "name", "displayName", "hasProtection" };
        final var labelsBuilder = client.security().dataSecurityAndGovernance().sensitivityLabels();
        final List<SensitivityLabel> topLevel = new ArrayList<>();
        paginate(labelsBuilder.get(rc -> rc.queryParameters.select = select), SensitivityLabelCollectionResponse::getValue,
                nextLink -> labelsBuilder.withUrl(nextLink).get(), topLevel::add);

        final Map<String, SensitivityLabelEntry> catalog = new HashMap<>();
        topLevel.stream()
                .filter(label -> StringUtil.isNotBlank(label.getId()))
                .forEach(label -> catalog.put(label.getId().toLowerCase(Locale.ROOT), new SensitivityLabelEntry(label, null)));
        for (final SensitivityLabel parent : topLevel) {
            if (StringUtil.isBlank(parent.getId())) {
                continue;
            }
            try {
                final var sublabelsBuilder = labelsBuilder.bySensitivityLabelId(parent.getId()).sublabels();
                paginate(sublabelsBuilder.get(rc -> rc.queryParameters.select = select), SensitivityLabelCollectionResponse::getValue,
                        nextLink -> sublabelsBuilder.withUrl(nextLink).get(), sublabel -> {
                            if (StringUtil.isNotBlank(sublabel.getId())) {
                                // Overwrites the entry of a sublabel the top-level list also returned.
                                catalog.put(sublabel.getId().toLowerCase(Locale.ROOT), new SensitivityLabelEntry(sublabel, parent));
                            }
                        });
            } catch (final ApiException e) {
                if (e.getResponseStatusCode() == 401 || e.getResponseStatusCode() == 403) {
                    throw e;
                }
                logger.warn("Failed to read the sublabels of sensitivity label {} (status={})", parent.getId(), e.getResponseStatusCode(),
                        e);
            }
        }
        logger.info("Loaded {} sensitivity label definitions", catalog.size());
        return Collections.unmodifiableMap(catalog);
    }

    /**
     * A sensitivity label definition, together with the definition of its parent label when it
     * is a sublabel.
     *
     * @param label the label definition
     * @param parent the parent label's definition, or {@code null} for a top-level label
     */
    public record SensitivityLabelEntry(SensitivityLabel label, SensitivityLabel parent) {
    }

    /**
     * Reads an {@code extractSensitivityLabels} response whose {@code labels} sit either at the
     * top level or inside {@code value}.
     */
    static final class ExtractSensitivityLabelsEnvelope implements Parsable {

        private List<SensitivityLabelAssignment> labels;

        private ExtractSensitivityLabelsResult value;

        /**
         * Returns the labels found in either shape.
         *
         * @return the labels, or {@code null} when the response carried no {@code labels} property
         */
        List<SensitivityLabelAssignment> getLabels() {
            if (labels != null) {
                return labels;
            }
            return value != null ? value.getLabels() : null;
        }

        @Override
        public Map<String, java.util.function.Consumer<ParseNode>> getFieldDeserializers() {
            final Map<String, java.util.function.Consumer<ParseNode>> deserializers = new HashMap<>();
            deserializers.put("labels",
                    n -> labels = n.getCollectionOfObjectValues(SensitivityLabelAssignment::createFromDiscriminatorValue));
            deserializers.put("value", n -> value = n.getObjectValue(ExtractSensitivityLabelsResult::createFromDiscriminatorValue));
            return deserializers;
        }

        @Override
        public void serialize(final SerializationWriter writer) {
            throw new UnsupportedOperationException("A response envelope is never sent.");
        }
    }

    /**
     * Retrieves a page of drive items within a drive.
     *
     * @param driveId The ID of the drive.
     * @param itemId The ID of the parent drive item, or null for the root.
     * @return A DriveItemCollectionResponse containing the drive items.
     * @throws IllegalArgumentException if driveId is null or empty
     */
    public DriveItemCollectionResponse getDriveItemPage(final String driveId, final String itemId) {
        // Validate driveId to prevent malformed drive ID errors
        if (driveId == null || driveId.trim().isEmpty()) {
            throw new IllegalArgumentException("Drive ID cannot be null or empty");
        }

        if (logger.isDebugEnabled()) {
            logger.debug("Getting drive item page - Drive ID: {}, Parent Item ID: {}", driveId, itemId != null ? itemId : "root");
        }
        DriveItemCollectionResponse response;
        if (itemId == null) {
            response = client.drives().byDriveId(driveId).items().byDriveItemId("root").children().get();
        } else {
            response = client.drives().byDriveId(driveId).items().byDriveItemId(itemId).children().get();
        }
        if (logger.isDebugEnabled()) {
            logger.debug("Retrieved {} drive items for Drive ID: {}, Parent Item ID: {}",
                    response.getValue() != null ? response.getValue().size() : 0, driveId, itemId != null ? itemId : "root");
        }
        return response;
    }

    /**
     * Retrieves the next page of drive permissions using the provided nextLink URL.
     *
     * @param driveId The ID of the drive.
     * @param itemId The ID of the drive item.
     * @param nextLink The nextLink URL from a previous response.
     * @return A PermissionCollectionResponse containing the next page of permissions.
     */
    public PermissionCollectionResponse getDrivePermissionsByNextLink(final String driveId, final String itemId, final String nextLink) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting drive permissions via next link - Drive ID: {}, Item ID: {}", driveId, itemId);
        }
        final PermissionCollectionResponse response =
                client.drives().byDriveId(driveId).items().byDriveItemId(itemId).permissions().withUrl(nextLink).get();
        if (logger.isDebugEnabled()) {
            logger.debug("Retrieved {} drive permissions via next link for Drive ID: {}, Item ID: {}",
                    response.getValue() != null ? response.getValue().size() : 0, driveId, itemId);
        }
        return response;
    }

    /**
     * Retrieves the next page of drive items using the provided nextLink URL.
     *
     * @param driveId The ID of the drive.
     * @param itemId The ID of the drive item.
     * @param nextLink The nextLink URL from a previous response.
     * @return A DriveItemCollectionResponse containing the next page of items.
     */
    public DriveItemCollectionResponse getDriveItemsByNextLink(final String driveId, final String itemId, final String nextLink) {
        return nextPage(() -> client.drives().byDriveId(driveId).items().byDriveItemId(itemId).children().withUrl(nextLink).get());
    }

    /**
     * Retrieves a user by their ID.
     * In SDK v6, query options are applied using requestConfiguration lambda.
     *
     * @param userId The ID of the user.
     * @param options A list of options for the request (deprecated - kept for API compatibility).
     * @return The User object.
     */
    public User getUser(final String userId, final List<? extends Object> options) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        return client.users().byUserId(userId).get(requestConfiguration -> {
            // Select only essential fields to improve performance
            requestConfiguration.queryParameters.select =
                    new String[] { "id", "displayName", "mail", "userPrincipalName", "assignedLicenses", "jobTitle", "department" };
        });
    }

    /**
     * Retrieves a user by their ID with only assignedLicenses field for license checking.
     * This is a highly optimized method for license verification.
     *
     * @param userId The ID of the user.
     * @return The User object with only assignedLicenses field populated.
     */
    public User getUserForLicenseCheck(final String userId) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        return client.users().byUserId(userId).get(requestConfiguration -> {
            // Select only assignedLicenses field to minimize data transfer
            requestConfiguration.queryParameters.select = new String[] { "id", "assignedLicenses" };
        });
    }

    /**
     * Retrieves a list of users, processing each user with the provided consumer.
     * In SDK v6, query options are applied using requestConfiguration lambda.
     * Note: License filtering is done post-retrieval to avoid Microsoft Graph API limitations.
     *
     * @param options A list of query options for the request (deprecated - kept for API compatibility).
     * @param consumer A consumer to process each User object.
     */
    public void getUsers(final List<Object> options, final Consumer<User> consumer) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        final UserCollectionResponse response = client.users().get(requestConfiguration -> {
            // Select only essential fields to improve performance and include assignedLicenses for license checking
            requestConfiguration.queryParameters.select =
                    new String[] { "id", "displayName", "mail", "userPrincipalName", "assignedLicenses" };
            // Remove complex filters - license checking will be done after retrieval
            // This avoids "Complex query on property assignedLicenses is not supported" error
        });

        paginate(response, UserCollectionResponse::getValue, nextLink -> client.users().withUrl(nextLink).get(), consumer::accept);
    }

    /**
     * Retrieves the group IDs associated with an email address.
     *
     * @param email The email address to search for.
     * @return An array of group IDs.
     */
    public String[] getGroupIdsByEmail(final String email) {
        try {
            return groupIdCache.get(email);
        } catch (final ExecutionException e) {
            logger.warn("Failed to get group ids.", e);
            return StringUtil.EMPTY_STRINGS;
        }
    }

    /**
     * Retrieves a list of groups, processing each group with the provided consumer.
     * In SDK v6, query options are applied using requestConfiguration lambda.
     *
     * @param options A list of query options for the request (deprecated - kept for API compatibility).
     * @param consumer A consumer to process each Group object.
     */
    public void getGroups(final List<Object> options, final Consumer<Group> consumer) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        final GroupCollectionResponse response = client.groups().get(requestConfiguration -> {
            // Select only essential fields to improve performance
            requestConfiguration.queryParameters.select =
                    new String[] { "id", "displayName", "mail", "groupTypes", "resourceProvisioningOptions", "visibility" };
            requestConfiguration.queryParameters.orderby = new String[] { "displayName" };
        });

        paginate(response, GroupCollectionResponse::getValue, nextLink -> client.groups().withUrl(nextLink).get(), consumer::accept);
    }

    /**
     * Retrieves Microsoft 365 groups (Unified groups) only, processing each group with the provided consumer.
     * This method filters for groups with groupTypes containing 'Unified' at the server level for efficiency.
     *
     * @param consumer A consumer to process each Group object.
     */
    public void getMicrosoft365Groups(final Consumer<Group> consumer) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        final GroupCollectionResponse response = client.groups().get(requestConfiguration -> {
            // Filter for Microsoft 365 groups (Unified groups) only at server level
            requestConfiguration.queryParameters.filter = "groupTypes/any(c:c eq 'Unified')";
            // Select only essential fields to improve performance
            requestConfiguration.queryParameters.select =
                    new String[] { "id", "displayName", "mail", "groupTypes", "resourceProvisioningOptions" };
            // Removed orderby as it's not supported with advanced filters and ConsistencyLevel:eventual
            // Required for advanced queries
            requestConfiguration.queryParameters.count = true;
            requestConfiguration.headers.add("ConsistencyLevel", "eventual");
        });

        paginate(response, GroupCollectionResponse::getValue, nextLink -> client.groups().withUrl(nextLink).get(), consumer::accept);
    }

    /**
     * Retrieves a group by its ID.
     *
     * @param id The ID of the group.
     * @return The Group object, or null if not found.
     */
    public Group getGroupById(final String id) {
        try {
            final Group group = client.groups().byGroupId(id).get(requestConfiguration -> {
                requestConfiguration.queryParameters.select = new String[] { "id", "displayName", "mail", "description",
                        "resourceProvisioningOptions", "visibility", "groupTypes" };
            });
            if (logger.isDebugEnabled() && group != null) {
                logger.debug("Group: {}", ToStringBuilder.reflectionToString(group));
            }
            return group;
        } catch (final ApiException e) {
            if (e.getResponseStatusCode() == 404) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Group not found: {}", id);
                }
                return null;
            }
            throw e;
        }
    }

    /**
     * Validates that an owner id was supplied for scopes that require one.
     *
     * <p>{@link NotebookScope#USER} may be resolved with a null id via {@code /me}, but
     * {@link NotebookScope#SITE} and {@link NotebookScope#GROUP} have no such fallback.</p>
     *
     * @param scope which Graph root the notebook lives under
     * @param ownerId the user, site or group id
     */
    private void requireOwnerId(final NotebookScope scope, final String ownerId) {
        if (scope != NotebookScope.USER && StringUtil.isBlank(ownerId)) {
            throw new IllegalArgumentException("ownerId is required for scope " + scope);
        }
    }

    /**
     * Whether this client authenticates as a delegated (app+user) identity rather than app-only.
     *
     * <p>The Microsoft Graph OneNote API stopped accepting app-only tokens on 2025-03-31 and
     * answers every {@code /onenote/} request made with one with a 401. A caller that sees a 401
     * from such a request uses this to tell "your credentials are wrong" apart from "this API no
     * longer accepts the kind of credential you configured", which have completely different
     * fixes.</p>
     *
     * @return true when the credential is a delegated one, false when it is app-only
     */
    public boolean isDelegatedAuth() {
        return delegatedAuth;
    }

    /**
     * Retrieves a page of notebooks for the given owner.
     *
     * @param scope which Graph root the notebooks live under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @return a NotebookCollectionResponse containing the notebooks.
     */
    public NotebookCollectionResponse getNotebookPage(final NotebookScope scope, final String ownerId) {
        requireOwnerId(scope, ownerId);
        return switch (scope) {
        case SITE -> client.sites().bySiteId(ownerId).onenote().notebooks().get();
        case GROUP -> client.groups().byGroupId(ownerId).onenote().notebooks().get();
        case USER -> ownerId != null ? client.users().byUserId(ownerId).onenote().notebooks().get()
                : client.me().onenote().notebooks().get();
        };
    }

    /**
     * Retrieves the next page of notebooks of the given owner.
     *
     * @param scope which Graph root the notebooks live under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param nextLink the {@code @odata.nextLink} of the previous page
     * @return a NotebookCollectionResponse containing the notebooks.
     */
    public NotebookCollectionResponse getNotebookPageByNextLink(final NotebookScope scope, final String ownerId, final String nextLink) {
        requireOwnerId(scope, ownerId);
        return nextPage(() -> switch (scope) {
        case SITE -> client.sites().bySiteId(ownerId).onenote().notebooks().withUrl(nextLink).get();
        case GROUP -> client.groups().byGroupId(ownerId).onenote().notebooks().withUrl(nextLink).get();
        case USER -> ownerId != null ? client.users().byUserId(ownerId).onenote().notebooks().withUrl(nextLink).get()
                : client.me().onenote().notebooks().withUrl(nextLink).get();
        });
    }

    /**
     * Retrieves all sections within a notebook.
     *
     * @param scope which Graph root the notebook lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param notebookId The ID of the notebook.
     * @return A list of OnenoteSection objects.
     */
    protected List<OnenoteSection> getSections(final NotebookScope scope, final String ownerId, final String notebookId) {
        requireOwnerId(scope, ownerId);
        OnenoteSectionCollectionResponse response = switch (scope) {
        case SITE -> client.sites().bySiteId(ownerId).onenote().notebooks().byNotebookId(notebookId).sections().get();
        case GROUP -> client.groups().byGroupId(ownerId).onenote().notebooks().byNotebookId(notebookId).sections().get();
        case USER -> ownerId != null ? client.users().byUserId(ownerId).onenote().notebooks().byNotebookId(notebookId).sections().get()
                : client.me().onenote().notebooks().byNotebookId(notebookId).sections().get();
        };
        final List<OnenoteSection> sections = new ArrayList<>();

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            sections.addAll(response.getValue());

            // Check if there's a next page
            if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                // No more pages, exit loop
                break;
            }
            // Request the next page using the nextLink URL
            final String nextLink = response.getOdataNextLink();
            response = nextPage(() -> switch (scope) {
            case SITE -> client.sites().bySiteId(ownerId).onenote().notebooks().byNotebookId(notebookId).sections().withUrl(nextLink).get();
            case GROUP -> client.groups()
                    .byGroupId(ownerId)
                    .onenote()
                    .notebooks()
                    .byNotebookId(notebookId)
                    .sections()
                    .withUrl(nextLink)
                    .get();
            case USER -> ownerId != null
                    ? client.users().byUserId(ownerId).onenote().notebooks().byNotebookId(notebookId).sections().withUrl(nextLink).get()
                    : client.me().onenote().notebooks().byNotebookId(notebookId).sections().withUrl(nextLink).get();
            });
        }
        return sections;
    }

    /**
     * Retrieves the section groups which are directly under a notebook.
     *
     * @param scope which Graph root the notebook lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param notebookId The ID of the notebook.
     * @return A list of SectionGroup objects.
     */
    protected List<SectionGroup> getSectionGroups(final NotebookScope scope, final String ownerId, final String notebookId) {
        requireOwnerId(scope, ownerId);
        return readAllPages(url -> switch (scope) {
        case SITE -> {
            final var request = client.sites().bySiteId(ownerId).onenote().notebooks().byNotebookId(notebookId).sectionGroups();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        case GROUP -> {
            final var request = client.groups().byGroupId(ownerId).onenote().notebooks().byNotebookId(notebookId).sectionGroups();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        case USER -> {
            final var user = ownerId != null ? client.users().byUserId(ownerId) : client.me();
            final var request = user.onenote().notebooks().byNotebookId(notebookId).sectionGroups();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        }, SectionGroupCollectionResponse::getValue);
    }

    /**
     * Retrieves the section groups which are directly under a section group.
     *
     * @param scope which Graph root the section group lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param sectionGroupId The ID of the section group.
     * @return A list of SectionGroup objects.
     */
    protected List<SectionGroup> getChildSectionGroups(final NotebookScope scope, final String ownerId, final String sectionGroupId) {
        requireOwnerId(scope, ownerId);
        return readAllPages(url -> switch (scope) {
        case SITE -> {
            final var request = client.sites().bySiteId(ownerId).onenote().sectionGroups().bySectionGroupId(sectionGroupId).sectionGroups();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        case GROUP -> {
            final var request =
                    client.groups().byGroupId(ownerId).onenote().sectionGroups().bySectionGroupId(sectionGroupId).sectionGroups();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        case USER -> {
            final var user = ownerId != null ? client.users().byUserId(ownerId) : client.me();
            final var request = user.onenote().sectionGroups().bySectionGroupId(sectionGroupId).sectionGroups();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        }, SectionGroupCollectionResponse::getValue);
    }

    /**
     * Retrieves the sections which are directly under a section group.
     *
     * @param scope which Graph root the section group lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param sectionGroupId The ID of the section group.
     * @return A list of OnenoteSection objects.
     */
    protected List<OnenoteSection> getSectionGroupSections(final NotebookScope scope, final String ownerId, final String sectionGroupId) {
        requireOwnerId(scope, ownerId);
        return readAllPages(url -> switch (scope) {
        case SITE -> {
            final var request = client.sites().bySiteId(ownerId).onenote().sectionGroups().bySectionGroupId(sectionGroupId).sections();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        case GROUP -> {
            final var request = client.groups().byGroupId(ownerId).onenote().sectionGroups().bySectionGroupId(sectionGroupId).sections();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        case USER -> {
            final var user = ownerId != null ? client.users().byUserId(ownerId) : client.me();
            final var request = user.onenote().sectionGroups().bySectionGroupId(sectionGroupId).sections();
            yield url == null ? request.get() : request.withUrl(url).get();
        }
        }, OnenoteSectionCollectionResponse::getValue);
    }

    /**
     * Reads every page of a listing.
     *
     * @param request requests the first page when given null, otherwise the page at the given {@code @odata.nextLink}
     * @param values the entries of a page
     * @return the entries of all pages
     */
    private static <R extends BaseCollectionPaginationCountResponse, T> List<T> readAllPages(final Function<String, R> request,
            final Function<R, List<T>> values) {
        final List<T> list = new ArrayList<>();
        R response = request.apply(null);
        while (response != null && values.apply(response) != null) {
            list.addAll(values.apply(response));
            if (StringUtil.isEmpty(response.getOdataNextLink())) {
                break;
            }
            final String nextLink = response.getOdataNextLink();
            response = nextPage(() -> request.apply(nextLink));
        }
        return list;
    }

    /**
     * Retrieves all pages within a section.
     *
     * @param scope which Graph root the section lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param sectionId The ID of the section.
     * @return A list of OnenotePage objects.
     */
    protected List<OnenotePage> getPages(final NotebookScope scope, final String ownerId, final String sectionId) {
        requireOwnerId(scope, ownerId);
        OnenotePageCollectionResponse response = switch (scope) {
        case SITE -> client.sites().bySiteId(ownerId).onenote().sections().byOnenoteSectionId(sectionId).pages().get();
        case GROUP -> client.groups().byGroupId(ownerId).onenote().sections().byOnenoteSectionId(sectionId).pages().get();
        case USER -> ownerId != null ? client.users().byUserId(ownerId).onenote().sections().byOnenoteSectionId(sectionId).pages().get()
                : client.me().onenote().sections().byOnenoteSectionId(sectionId).pages().get();
        };
        final List<OnenotePage> pages = new ArrayList<>();

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            pages.addAll(response.getValue());

            // Check if there's a next page
            if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                // No more pages, exit loop
                break;
            }
            // Request the next page using the nextLink URL
            final String nextLink = response.getOdataNextLink();
            response = nextPage(() -> switch (scope) {
            case SITE -> client.sites()
                    .bySiteId(ownerId)
                    .onenote()
                    .sections()
                    .byOnenoteSectionId(sectionId)
                    .pages()
                    .withUrl(nextLink)
                    .get();
            case GROUP -> client.groups()
                    .byGroupId(ownerId)
                    .onenote()
                    .sections()
                    .byOnenoteSectionId(sectionId)
                    .pages()
                    .withUrl(nextLink)
                    .get();
            case USER -> ownerId != null
                    ? client.users().byUserId(ownerId).onenote().sections().byOnenoteSectionId(sectionId).pages().withUrl(nextLink).get()
                    : client.me().onenote().sections().byOnenoteSectionId(sectionId).pages().withUrl(nextLink).get();
            });
        }
        return pages;
    }

    /**
     * Retrieves the contents of a OneNote section as a single string.
     *
     * @param scope which Graph root the section lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param section The OnenoteSection to retrieve contents from.
     * @return A string containing the concatenated contents of the section.
     */
    protected String getSectionContents(final NotebookScope scope, final String ownerId, final OnenoteSection section) {
        final StringBuilder sb = new StringBuilder();
        sb.append(section.getDisplayName()).append('\n');
        final List<OnenotePage> pages = getPages(scope, ownerId, section.getId());
        Collections.reverse(pages);
        sb.append(pages.stream().map(page -> getPageContents(scope, ownerId, page)).collect(Collectors.joining("\n")));
        return sb.toString();
    }

    /**
     * Retrieves the contents of a section group, including the section groups nested in it, as a single string.
     *
     * @param scope which Graph root the section group lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param sectionGroup The SectionGroup to retrieve contents from.
     * @return A string containing the concatenated contents of the section group.
     */
    protected String getSectionGroupContents(final NotebookScope scope, final String ownerId, final SectionGroup sectionGroup) {
        final List<OnenoteSection> sections = getSectionGroupSections(scope, ownerId, sectionGroup.getId());
        Collections.reverse(sections);
        final List<String> contents = new ArrayList<>();
        contents.add(sectionGroup.getDisplayName());
        sections.forEach(section -> contents.add(getSectionContents(scope, ownerId, section)));
        getChildSectionGroups(scope, ownerId, sectionGroup.getId())
                .forEach(child -> contents.add(getSectionGroupContents(scope, ownerId, child)));
        return String.join("\n", contents);
    }

    /**
     * Retrieves the contents of a OneNote page as a single string.
     *
     * @param scope which Graph root the page lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param page The OnenotePage to retrieve contents from.
     * @return A string containing the contents of the page.
     */
    protected String getPageContents(final NotebookScope scope, final String ownerId, final OnenotePage page) {
        requireOwnerId(scope, ownerId);
        final StringBuilder sb = new StringBuilder();
        sb.append(page.getTitle()).append('\n');
        try (final InputStream in = download(() -> switch (scope) {
        case SITE -> client.sites().bySiteId(ownerId).onenote().pages().byOnenotePageId(page.getId()).content().get();
        case GROUP -> client.groups().byGroupId(ownerId).onenote().pages().byOnenotePageId(page.getId()).content().get();
        case USER -> ownerId != null ? client.users().byUserId(ownerId).onenote().pages().byOnenotePageId(page.getId()).content().get()
                : client.me().onenote().pages().byOnenotePageId(page.getId()).content().get();
        })) {
            sb.append(ComponentUtil.getExtractorFactory()
                    .builder(in, Collections.emptyMap())
                    .maxContentLength(maxContentLength)
                    .extract()
                    .getContent());
        } catch (final Exception e) {
            rethrowTransientDownloadFailure(e);
            if (!ComponentUtil.getFessConfig().isCrawlerIgnoreContentException()) {
                throw new DataStoreCrawlingException(page.getTitle(), "Failed to get contents: " + page.getId(), e);
            }
            if (logger.isDebugEnabled()) {
                logger.warn("Failed to get contents of Page: {}", page.getTitle(), e);
            } else {
                logger.warn("Failed to get contents of Page: {}. {}", page.getTitle(), e.getMessage());
            }
        }
        return sb.toString();
    }

    /**
     * Retrieves the content of a notebook as a single string.
     *
     * @param scope which Graph root the notebook lives under
     * @param ownerId the user, site or group id; null means the signed-in user, and is only valid for {@link NotebookScope#USER}
     * @param notebookId The ID of the notebook.
     * @return A string containing the concatenated contents of the notebook.
     */
    public String getNotebookContent(final NotebookScope scope, final String ownerId, final String notebookId) {
        try {
            final List<OnenoteSection> sections = getSections(scope, ownerId, notebookId);
            Collections.reverse(sections);
            final List<String> contents = new ArrayList<>();
            sections.forEach(section -> contents.add(getSectionContents(scope, ownerId, section)));
            getSectionGroups(scope, ownerId, notebookId).forEach(group -> contents.add(getSectionGroupContents(scope, ownerId, group)));
            return String.join("\n", contents);
        } catch (final CrawlingAccessException e) {
            throw e;
        } catch (final RuntimeException e) {
            // a section or page listing which failed is a failed download too
            if (isTransientFailure(e)) {
                throw new ContentDownloadException(e);
            }
            throw e;
        }
    }

    /**
     * Retrieves a site by its ID.
     *
     * @param id The ID of the site, or "root" for the root site.
     * @return The Site object.
     */
    public Site getSite(final String id) {
        final String siteId = StringUtil.isNotBlank(id) ? id : "root";
        if (logger.isDebugEnabled()) {
            logger.debug("Getting site with ID: {} (resolved to: {})", id, siteId);
        }
        try {
            final Site site = client.sites().bySiteId(siteId).get();
            if (logger.isDebugEnabled()) {
                logger.debug("Successfully retrieved site - ID: {}, DisplayName: {}, WebUrl: {}", site.getId(), site.getDisplayName(),
                        site.getWebUrl());
            }
            return site;
        } catch (final Exception e) {
            logger.warn("Failed to get site with ID: {}", siteId, e);
            throw e;
        }
    }

    /**
     * Retrieves all sites with pagination support.
     *
     * <p>A bare {@code GET /sites} lists the tenant's sites under application permissions, but
     * answers 200 with an empty list under delegated authentication (the only kind
     * {@code OneNoteDataStore} can use), where the documented way to enumerate sites is
     * {@code GET /sites?search=*} (plain {@code search}, not {@code $search}, which Graph rejects
     * for {@code *}). So when the bare listing comes back empty, it is retried once with that
     * search; it lists the sites the signed-in account can reach.</p>
     *
     * @param consumer A consumer to process each Site object.
     */
    public void getSites(final Consumer<Site> consumer) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting all sites with pagination support");
        }

        try {
            SiteCollectionResponse response = client.sites().get();
            if (response == null || response.getValue() == null || response.getValue().isEmpty()) {
                if (logger.isDebugEnabled()) {
                    logger.debug("GET /sites returned no sites; retrying with search=*");
                }
                // The SDK's typed search property is sent as "$search", which Graph parses as a
                // KQL query and rejects for "*". The sites search takes the plain "search"
                // parameter, which the SDK cannot express, so the URL is built by hand.
                response = client.sites().withUrl(client.getRequestAdapter().getBaseUrl() + "/sites?search=*").get();
            }
            int pageCount = 0;
            int totalSites = 0;

            // Handle pagination with odata.nextLink
            while (response != null && response.getValue() != null) {
                pageCount++;
                final List<Site> sites = response.getValue();
                totalSites += sites.size();

                if (logger.isDebugEnabled()) {
                    logger.debug("Processing sites page {} with {} sites (total so far: {})", pageCount, sites.size(), totalSites);
                }

                sites.forEach(site -> {
                    consumer.accept(site);
                    getSiteChildren(site.getId(), consumer);
                });

                // Check if there's a next page
                if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                    // No more pages, exit loop
                    if (logger.isDebugEnabled()) {
                        logger.debug("Site pagination completed - processed {} pages with total {} sites", pageCount, totalSites);
                    }
                    break;
                }
                if (logger.isDebugEnabled()) {
                    logger.debug("Found next link, continuing to page {}", pageCount + 1);
                }
                // Request the next page using the nextLink URL
                response = client.sites().withUrl(response.getOdataNextLink()).get();
            }
        } catch (final Exception e) {
            logger.warn("Failed to get sites", e);
            throw e;
        }
    }

    /**
     * Retrieves child sites (sub-sites) for a specific SharePoint site with pagination support.
     *
     * @param siteId The ID of the parent site.
     * @param consumer A consumer to process each child Site object.
     */
    public void getSiteChildren(final String siteId, final Consumer<Site> consumer) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting child sites for site: {}", siteId);
        }

        final String url = "https://graph.microsoft.com/v1.0/sites/" + siteId + "/sites";
        SiteCollectionResponse response;
        try {
            response = client.sites().bySiteId(siteId).sites().get();
        } catch (final Exception e) {
            listingFailures.add(new ListingFailure(url, e));
            return;
        }
        int pageCount = 0;
        int totalChildSites = 0;

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            pageCount++;
            final List<Site> childSites = response.getValue();
            totalChildSites += childSites.size();

            if (logger.isDebugEnabled()) {
                logger.debug("Processing child sites page {} with {} sites for parent {} (total so far: {})", pageCount, childSites.size(),
                        siteId, totalChildSites);
            }

            // outside the try blocks: what the consumer throws is not a failure of this listing
            childSites.forEach(site -> {
                consumer.accept(site);
                getSiteChildren(site.getId(), consumer);
            });

            // Check if there's a next page
            final String nextLink = response.getOdataNextLink();
            if (nextLink == null || nextLink.isEmpty()) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Child site pagination completed for {} - processed {} pages with total {} child sites", siteId, pageCount,
                            totalChildSites);
                }
                break;
            }

            if (logger.isDebugEnabled()) {
                logger.debug("Found next link for child sites, continuing to page {}", pageCount + 1);
            }

            // Request the next page using the nextLink URL
            try {
                response = nextPage(() -> client.sites().bySiteId(siteId).sites().withUrl(nextLink).get());
            } catch (final NextPageException e) {
                listingFailures.add(new ListingFailure(url, e));
                return;
            }
        }
    }

    /**
     * Retrieves lists from a specific site.
     *
     * @param siteId The ID of the site.
     * @param consumer A consumer to process each List object.
     */
    public void getSiteLists(final String siteId, final Consumer<com.microsoft.graph.models.List> consumer) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting lists for site: {}", siteId);
        }

        if (StringUtil.isBlank(siteId)) {
            if (logger.isDebugEnabled()) {
                logger.debug("Site ID is blank, skipping list retrieval");
            }
            return;
        }

        try {
            // Get lists with system facet information
            // Note: system facet is not included by default, so we use $select to explicitly request it
            // along with commonly used fields to ensure compatibility
            ListCollectionResponse response = client.sites().bySiteId(siteId).lists().get(requestConfiguration -> {
                requestConfiguration.queryParameters.select = new String[] { "id", "name", "displayName", "description", "webUrl", "list",
                        "system", "createdDateTime", "lastModifiedDateTime", "createdBy", "lastModifiedBy" };
                if (logger.isDebugEnabled()) {
                    logger.debug("Request configured to select extended list properties including system facet for site: {}", siteId);
                }
            });

            int pageCount = 0;
            int totalLists = 0;

            // Handle pagination with odata.nextLink
            while (response != null && response.getValue() != null) {
                pageCount++;
                final List<com.microsoft.graph.models.List> lists = response.getValue();
                totalLists += lists.size();

                if (logger.isDebugEnabled()) {
                    logger.debug("Processing lists page {} with {} lists for site {} (total so far: {})", pageCount, lists.size(), siteId,
                            totalLists);
                }

                lists.forEach(consumer::accept);

                // Check if there's a next page
                if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                    // No more pages, exit loop
                    if (logger.isDebugEnabled()) {
                        logger.debug("List pagination completed for site {} - processed {} pages with total {} lists", siteId, pageCount,
                                totalLists);
                    }
                    break;
                }
                if (logger.isDebugEnabled()) {
                    logger.debug("Found next link for lists, continuing to page {} for site: {}", pageCount + 1, siteId);
                }
                // Request the next page using the nextLink URL
                final String nextLink = response.getOdataNextLink();
                response = nextPage(() -> client.sites().bySiteId(siteId).lists().withUrl(nextLink).get());
            }
        } catch (final Exception e) {
            logger.warn("Failed to get lists for site: {}", siteId, e);
            throw e;
        }
    }

    /**
     * Retrieves a specific list from a site.
     *
     * @param siteId The ID of the site.
     * @param listId The ID of the list.
     * @return The List object.
     */
    public com.microsoft.graph.models.List getList(final String siteId, final String listId) {
        return client.sites().bySiteId(siteId).lists().byListId(listId).get(requestConfiguration -> {
            requestConfiguration.queryParameters.select = new String[] { "id", "name", "displayName", "description", "webUrl", "list",
                    "system", "createdDateTime", "lastModifiedDateTime", "createdBy", "lastModifiedBy" };
        });
    }

    /**
     * Retrieves the column definitions of a specific list with pagination support.
     *
     * @param siteId The ID of the site.
     * @param listId The ID of the list.
     * @param consumer A consumer to process each ColumnDefinition object.
     */
    public void getListColumns(final String siteId, final String listId, final Consumer<ColumnDefinition> consumer) {
        final ColumnDefinitionCollectionResponse response = client.sites().bySiteId(siteId).lists().byListId(listId).columns().get();
        paginate(response, ColumnDefinitionCollectionResponse::getValue,
                nextLink -> nextPage(() -> client.sites().bySiteId(siteId).lists().byListId(listId).columns().withUrl(nextLink).get()),
                consumer::accept);
    }

    /**
     * Retrieves all items from a specific list with pagination support.
     *
     * @param siteId The ID of the site.
     * @param listId The ID of the list.
     * @param consumer A consumer to process each ListItem object.
     */
    public void getListItems(final String siteId, final String listId, final Consumer<ListItem> consumer) {
        // Get list items with expanded fields to ensure content is available
        final ListItemCollectionResponse response = client.sites().bySiteId(siteId).lists().byListId(listId).items().get(config -> {
            config.queryParameters.expand = new String[] { "fields" };
            config.queryParameters.select = new String[] { "id", "createdDateTime", "lastModifiedDateTime", "webUrl", "fields" };
        });

        // Handle pagination with odata.nextLink
        paginate(response, ListItemCollectionResponse::getValue,
                nextLink -> nextPage(() -> client.sites().bySiteId(siteId).lists().byListId(listId).items().withUrl(nextLink).get()),
                consumer::accept);
    }

    /**
     * Retrieves a specific list item.
     *
     * @param siteId The ID of the site.
     * @param listId The ID of the list.
     * @param itemId The ID of the list item.
     * @return The ListItem object.
     */
    public ListItem getListItem(final String siteId, final String listId, final String itemId) {
        return client.sites().bySiteId(siteId).lists().byListId(listId).items().byListItemId(itemId).get();
    }

    /**
     * Retrieves a specific list item with expanded fields.
     *
     * @param siteId The ID of the site.
     * @param listId The ID of the list.
     * @param itemId The ID of the list item.
     * @param expandFields Whether to expand the fields property.
     * @return The ListItem object with expanded fields.
     */
    public ListItem getListItem(final String siteId, final String listId, final String itemId, final boolean expandFields) {
        if (!expandFields) {
            return getListItem(siteId, listId, itemId);
        }
        return client.sites().bySiteId(siteId).lists().byListId(listId).items().byListItemId(itemId).get(config -> {
            config.queryParameters.expand = new String[] { "fields" };
            config.queryParameters.select = new String[] { "id", "createdDateTime", "lastModifiedDateTime", "webUrl", "fields" };
        });
    }

    /**
     * Retrieves all items in a drive with recursive traversal and pagination support.
     *
     * @param driveId The ID of the drive.
     * @param consumer A consumer to process each DriveItem object.
     */
    public void getDriveItemsInDrive(final String driveId, final Consumer<com.microsoft.graph.models.DriveItem> consumer) {
        getDriveItemChildren(driveId, consumer, null);
    }

    /**
     * Recursively retrieves children of a drive item with pagination support.
     *
     * @param driveId The ID of the drive.
     * @param consumer A consumer to process each DriveItem object.
     * @param item The parent drive item (null for root).
     */
    protected void getDriveItemChildren(final String driveId, final Consumer<com.microsoft.graph.models.DriveItem> consumer,
            final com.microsoft.graph.models.DriveItem item) {
        if (logger.isDebugEnabled()) {
            logger.debug("Current item: {}", item != null ? item.getName() + " -> " + item.getWebUrl() : "root");
        }

        com.microsoft.graph.models.DriveItemCollectionResponse response;
        try {
            if (item != null) {
                consumer.accept(item);
                if (item.getFolder() == null) {
                    return;
                }
            }

            response = getDriveItemPage(driveId, item != null ? item.getId() : null);

            // Handle pagination with odata.nextLink
            while (response != null && response.getValue() != null) {
                response.getValue().forEach(child -> getDriveItemChildren(driveId, consumer, child));

                // Check if there's a next page
                if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                    // No more pages, exit loop
                    break;
                }
                // Request the next page using the nextLink URL
                try {
                    final String itemIdToUse = item != null ? item.getId() : "root";
                    response = getDriveItemsByNextLink(driveId, itemIdToUse, response.getOdataNextLink());
                } catch (final Exception e) {
                    logger.warn("Failed to get next page of drive items: {}", e.getMessage());
                    break;
                }
            }
        } catch (final com.microsoft.kiota.ApiException e) {
            if (e.getResponseStatusCode() == 404) {
                logger.debug("Drive item is not found.", e);
            } else {
                logger.warn("Failed to access a drive item.", e);
            }
        }
    }

    //    public SiteCollectionPage getSites() {
    //        return client.sites().buildRequest().get();
    //    }
    //
    //    public SiteCollectionPage getNextSitePage(final SiteCollectionPage page) {
    //        if (page.getNextPage() == null) {
    //            return null;
    //        }
    //        return page.getNextPage().buildRequest().get();
    //    }

    /**
     * Retrieves a drive by its ID.
     *
     * @param driveId The ID of the drive.
     * @return The Drive object.
     */
    public Drive getDrive(final String driveId) {
        if (driveId == null) {
            return client.me().drive().get();
        }
        return client.drives().byDriveId(driveId).get();
    }

    /**
     * Retrieves all drives, processing each drive with the provided consumer.
     * Implements pagination to handle large tenant environments with many SharePoint drives.
     *
     * @param consumer A consumer to process each Drive object.
     */
    // for testing
    public void getDrives(final Consumer<Drive> consumer) {
        final DriveCollectionResponse response = client.drives().get();

        // Handle pagination with odata.nextLink
        paginate(response, DriveCollectionResponse::getValue, nextLink -> client.drives().withUrl(nextLink).get(), consumer::accept);
    }

    /**
     * Retrieves all drives for a specific SharePoint site, processing each drive with the provided consumer.
     * Implements pagination to handle sites with many drives.
     *
     * @param siteId The ID of the SharePoint site.
     * @param includeSystem true to also list drives that carry the system facet (Style Library, Form Templates, ...).
     *        Graph hides those drives unless {@code system} is in {@code $select}, so the request selects the fields the
     *        data stores read plus {@code system} in that case; false sends no {@code $select}.
     * @param consumer A consumer to process each Drive object.
     */
    public void getSiteDrives(final String siteId, final boolean includeSystem, final Consumer<Drive> consumer) {
        final DriveCollectionResponse response = client.sites().bySiteId(siteId).drives().get(requestConfiguration -> {
            if (includeSystem) {
                requestConfiguration.queryParameters.select = new String[] { "id", "name", "description", "webUrl", "driveType", "system",
                        "createdDateTime", "lastModifiedDateTime" };
            }
        });

        // Handle pagination with odata.nextLink
        paginate(response, DriveCollectionResponse::getValue,
                nextLink -> nextPage(() -> client.sites().bySiteId(siteId).drives().withUrl(nextLink).get()), consumer::accept);
    }

    /**
     * Retrieves the drive for a specific user.
     *
     * @param userId the ID of the user
     * @return the user's drive
     */
    public Drive getUserDrive(final String userId) {
        return client.users().byUserId(userId).drive().get();
    }

    /**
     * Retrieves the drive for a specific group.
     *
     * @param groupId the ID of the group
     * @return the group's drive
     */
    public Drive getGroupDrive(final String groupId) {
        return client.groups().byGroupId(groupId).drive().get();
    }

    /**
     * Retrieves a list of Teams, processing each Team with the provided consumer.
     * Uses the /teams endpoint directly to ensure all teams are retrieved, including old teams
     * that may not have resourceProvisioningOptions set.
     * For each team, retrieves the corresponding Group object to provide full team details.
     *
     * @param options A list of query options for the request (deprecated - kept for API compatibility).
     * @param consumer A consumer to process each Group object representing a Team.
     */
    public void getTeams(final List<Object> options, final Consumer<Group> consumer) {
        // Use /teams endpoint to get all teams in the organization
        // This ensures we get ALL teams, including old teams that may not have resourceProvisioningOptions set
        TeamCollectionResponse response = client.teams().get();

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            // For each team, get the corresponding Group object to provide full details
            response.getValue().forEach(team -> {
                if (team.getId() != null) {
                    final Group group;
                    try {
                        // Retrieve the Group object using the team's ID
                        // Teams are backed by Microsoft 365 groups, so the team ID is also the group ID
                        group = client.groups().byGroupId(team.getId()).get(requestConfiguration -> {
                            // Select essential fields to improve performance
                            requestConfiguration.queryParameters.select = new String[] { "id", "displayName", "mail", "description",
                                    "resourceProvisioningOptions", "visibility" };
                        });
                    } catch (final Exception e) {
                        listingFailures.add(new ListingFailure("https://graph.microsoft.com/v1.0/groups/" + team.getId(), e));
                        return;
                    }
                    if (group != null) {
                        // /teams already established that this is a team; resourceProvisioningOptions
                        // is only consulted so a group that explicitly lists other workloads and not
                        // "Team" can be skipped. An absent or empty list is not a rejection.
                        if (isTeamAllowedByProvisioningOptions(group)) {
                            consumer.accept(group);
                        } else if (logger.isDebugEnabled()) {
                            logger.debug("Skipping team {} ({}): resourceProvisioningOptions {} does not contain 'Team'", team.getId(),
                                    group.getDisplayName(), group.getResourceProvisioningOptions());
                        }
                    }
                }
            });

            // Check if there's a next page
            if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                // No more pages, exit loop
                break;
            }
            // Request the next page using the nextLink URL
            response = client.teams().withUrl(response.getOdataNextLink()).get();
        }
    }

    /**
     * Decides whether the Group backing an entry returned by the {@code /teams} endpoint should be
     * crawled as a Team, based on its {@code resourceProvisioningOptions}.
     *
     * <p>The rule is: <strong>reject only when the list is present and does not contain
     * "Team"</strong>. A null, absent or empty list is accepted.</p>
     *
     * <p>The gate is deliberately one-sided because the caller enumerates {@code /teams}, so every
     * group reaching it is already a team; {@code resourceProvisioningOptions} can only contradict
     * that, never establish it. Teams created before Graph began stamping the property have it
     * absent, and rejecting those would defeat the reason {@code /teams} is enumerated rather than
     * {@code /groups}.</p>
     *
     * <p>The value comes from the typed accessor rather than {@code getAdditionalData()}: {@code
     * Group} declares this property, so Kiota registers a field deserializer for it and the value
     * never reaches the additional-data map.</p>
     *
     * @param group The Group object to check
     * @return false only when resourceProvisioningOptions is present and lacks "Team"; true otherwise
     */
    private boolean isTeamAllowedByProvisioningOptions(final Group group) {
        final List<String> provisioningOptions = group.getResourceProvisioningOptions();
        return provisioningOptions == null || provisioningOptions.isEmpty() || provisioningOptions.contains("Team");
    }

    /**
     * Retrieves a list of channels in a Team, processing each channel with the provided consumer.
     * In SDK v6, query options are applied using requestConfiguration lambda.
     *
     * @param options A list of query options for the request (deprecated - kept for API compatibility).
     * @param consumer A consumer to process each Channel object.
     * @param teamId The ID of the Team.
     */
    public void getChannels(final List<Object> options, final Consumer<Channel> consumer, final String teamId) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        ChannelCollectionResponse response = client.teams().byTeamId(teamId).channels().get(requestConfiguration -> {
            // Note: $select is not supported by the channels API.
            //       All channel properties are returned by default.
            addUnknownEnumPreference(requestConfiguration.headers);
        });

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            response.getValue()
                    .stream()
                    .filter(java.util.Objects::nonNull)
                    .sorted(Comparator.comparing(Channel::getDisplayName, Comparator.nullsLast(String.CASE_INSENSITIVE_ORDER)))
                    .forEach(consumer::accept);

            // Check if there's a next page
            if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                // No more pages, exit loop
                break;
            }
            // Request the next page using the nextLink URL
            final String nextLink = response.getOdataNextLink();
            response = nextPage(() -> client.teams()
                    .byTeamId(teamId)
                    .channels()
                    .withUrl(nextLink)
                    .get(requestConfiguration -> addUnknownEnumPreference(requestConfiguration.headers)));
        }
    }

    /** Without it Graph reports the membership type of a shared channel as {@code unknownFutureValue}. */
    private static void addUnknownEnumPreference(final RequestHeaders headers) {
        headers.add("Prefer", "include-unknown-enum-members");
    }

    /**
     * Retrieves a channel by its ID.
     *
     * @param teamId The ID of the Team.
     * @param id The ID of the channel.
     * @return The Channel object, or null if not found.
     */
    public Channel getChannelById(final String teamId, final String id) {
        final List<Channel> channelList = new ArrayList<>();
        getChannels(Collections.emptyList(), g -> {
            if (id.equals(g.getId())) {
                channelList.add(g);
            }
        }, teamId);
        if (logger.isDebugEnabled()) {
            channelList.forEach(channel -> logger.debug("Channel: {}", ToStringBuilder.reflectionToString(channel)));
        }
        if (channelList.size() == 1) {
            return channelList.get(0);
        }
        return null;
    }

    /**
     * Retrieves a list of messages from a Team channel, processing each message with the provided consumer.
     * In SDK v6, query options are applied using requestConfiguration lambda.
     *
     * @param options A list of query options for the request (deprecated - kept for API compatibility).
     * @param consumer A consumer to process each ChatMessage object.
     * @param teamId The ID of the Team.
     * @param channelId The ID of the channel.
     */
    public void getTeamMessages(final List<Object> options, final Consumer<ChatMessage> consumer, final String teamId,
            final String channelId) {
        // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
        ChatMessageCollectionResponse response =
                client.teams().byTeamId(teamId).channels().byChannelId(channelId).messages().get(requestConfiguration -> {
                    // Note: $select is not supported by the channel messages API.
                    //       All message properties are returned by default.
                    // Note: $orderby is not supported by the channel messages API
                    // Client-side sorting is applied below instead
                });

        // Handle pagination with odata.nextLink
        while (response != null && response.getValue() != null) {
            // Sort messages by createdDateTime in descending order (newest first)
            // API doesn't support $orderby, so we sort client-side
            response.getValue()
                    .stream()
                    .filter(java.util.Objects::nonNull)
                    .sorted(Comparator.comparing(ChatMessage::getCreatedDateTime, Comparator.nullsLast(Comparator.reverseOrder())))
                    .forEach(consumer::accept);

            // Check if there's a next page
            if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                // No more pages, exit loop
                break;
            }
            // Request the next page using the nextLink URL
            final String nextLink = response.getOdataNextLink();
            response = nextPage(() -> client.teams().byTeamId(teamId).channels().byChannelId(channelId).messages().withUrl(nextLink).get());
        }
    }

    /**
     * Retrieves a list of reply messages to a specific message in a Team channel,
     * processing each message with the provided consumer.
     *
     * @param options A list of query options for the request.
     * @param consumer A consumer to process each ChatMessage object.
     * @param teamId The ID of the Team.
     * @param channelId The ID of the channel.
     * @param messageId The ID of the message to retrieve replies for.
     */
    public void getTeamReplyMessages(final List<Object> options, final Consumer<ChatMessage> consumer, final String teamId,
            final String channelId, final String messageId) {
        final ChatMessageCollectionResponse response =
                client.teams().byTeamId(teamId).channels().byChannelId(channelId).messages().byChatMessageId(messageId).replies().get();

        // Handle pagination with odata.nextLink
        paginate(response, ChatMessageCollectionResponse::getValue,
                nextLink -> nextPage(() -> client.teams()
                        .byTeamId(teamId)
                        .channels()
                        .byChannelId(channelId)
                        .messages()
                        .byChatMessageId(messageId)
                        .replies()
                        .withUrl(nextLink)
                        .get()),
                consumer::accept);
    }

    /**
     * Retrieves a list of members in a channel, processing each member with the provided consumer.
     *
     * @param options A list of query options for the request.
     * @param consumer A consumer to process each ConversationMember object.
     * @param teamId The ID of the Team.
     * @param channelId The ID of the channel.
     */
    public void getChannelMembers(final List<Object> options, final Consumer<ConversationMember> consumer, final String teamId,
            final String channelId) {
        final ConversationMemberCollectionResponse response =
                client.teams().byTeamId(teamId).channels().byChannelId(channelId).members().get();

        // Handle pagination with odata.nextLink
        paginate(response, ConversationMemberCollectionResponse::getValue,
                nextLink -> nextPage(
                        () -> client.teams().byTeamId(teamId).channels().byChannelId(channelId).members().withUrl(nextLink).get()),
                consumer::accept);
    }

    /**
     * Retrieves all members of a channel. For a shared channel this includes the members of the teams it
     * is shared with, which {@link #getChannelMembers} does not return.
     *
     * @param consumer A consumer to process each ConversationMember object.
     * @param teamId The ID of the Team.
     * @param channelId The ID of the channel.
     */
    public void getChannelAllMembers(final Consumer<ConversationMember> consumer, final String teamId, final String channelId) {
        final ConversationMemberCollectionResponse response =
                client.teams().byTeamId(teamId).channels().byChannelId(channelId).allMembers().get();

        // Handle pagination with odata.nextLink
        paginate(response, ConversationMemberCollectionResponse::getValue,
                nextLink -> nextPage(
                        () -> client.teams().byTeamId(teamId).channels().byChannelId(channelId).allMembers().withUrl(nextLink).get()),
                consumer::accept);
    }

    /**
     * Retrieves a list of messages from a chat, processing each message with the provided consumer.
     * In SDK v6, query options are applied using requestConfiguration lambda.
     *
     * @param options A list of query options for the request (deprecated - kept for API compatibility).
     * @param consumer A consumer to process each ChatMessage object.
     * @param chatId The ID of the chat.
     */
    public void getChatMessages(final List<Object> options, final Consumer<ChatMessage> consumer, final String chatId) {
        if (logger.isDebugEnabled()) {
            logger.debug("Getting chat messages for chat: {} with options count: {}", chatId, options != null ? options.size() : 0);
        }

        if (StringUtil.isBlank(chatId)) {
            if (logger.isDebugEnabled()) {
                logger.debug("Chat ID is blank, skipping chat message retrieval");
            }
            return;
        }

        try {
            // Microsoft Graph SDK v6 uses requestConfiguration instead of QueryOption
            // Chat message endpoint rejects $select/$orderby; rely on default projection.
            ChatMessageCollectionResponse response = client.chats().byChatId(chatId).messages().get();

            int pageCount = 0;
            int totalMessages = 0;

            // Handle pagination with odata.nextLink
            while (response != null && response.getValue() != null) {
                pageCount++;
                final List<ChatMessage> messages = response.getValue();
                totalMessages += messages.size();

                if (logger.isDebugEnabled()) {
                    logger.debug("Processing chat messages page {} with {} messages for chat {} (total so far: {})", pageCount,
                            messages.size(), chatId, totalMessages);
                }

                messages.forEach(consumer::accept);

                // Check if there's a next page
                if (response.getOdataNextLink() == null || response.getOdataNextLink().isEmpty()) {
                    // No more pages, exit loop
                    if (logger.isDebugEnabled()) {
                        logger.debug("Chat message pagination completed for chat {} - processed {} pages with total {} messages", chatId,
                                pageCount, totalMessages);
                    }
                    break;
                }
                if (logger.isDebugEnabled()) {
                    logger.debug("Found next link for chat messages, continuing to page {} for chat: {}", pageCount + 1, chatId);
                }
                // Request the next page using the nextLink URL
                response = client.chats().byChatId(chatId).messages().withUrl(response.getOdataNextLink()).get();
            }
        } catch (final Exception e) {
            logger.warn("Failed to get chat messages for chat: {}", chatId, e);
            throw e;
        }
    }

    /**
     * Retrieves a mail folder of a user.
     *
     * @param userId The ID of the user.
     * @param folderName The ID or well-known name of the folder, for example {@code junkemail}.
     * @return The folder.
     */
    public MailFolder getMailFolder(final String userId, final String folderName) {
        return client.users().byUserId(userId).mailFolders().byMailFolderId(folderName).get(requestConfiguration -> {
            addMailPreferences(requestConfiguration.headers);
        });
    }

    /**
     * Retrieves the messages in all mail folders of a user, oldest first.
     *
     * @param userId The ID of the user.
     * @param consumer A consumer to process each Message object.
     */
    public void getMessages(final String userId, final Consumer<Message> consumer) {
        final MessageCollectionResponse response = client.users().byUserId(userId).messages().get(requestConfiguration -> {
            requestConfiguration.queryParameters.select = new String[] { "id", "subject", "from", "toRecipients", "ccRecipients", "body",
                    "parentFolderId", "isDraft", "webLink", "receivedDateTime", "sentDateTime", "createdDateTime", "lastModifiedDateTime" };
            requestConfiguration.queryParameters.orderby = new String[] { "receivedDateTime asc" };
            // a page carries the bodies, and a large one can time out
            requestConfiguration.queryParameters.top = 50;
            addMailPreferences(requestConfiguration.headers);
        });

        paginate(response, MessageCollectionResponse::getValue,
                nextLink -> client.users()
                        .byUserId(userId)
                        .messages()
                        .withUrl(nextLink)
                        .get(requestConfiguration -> addMailPreferences(requestConfiguration.headers)),
                consumer::accept);
    }

    /** The headers are not part of a next link, so every request of the mail crawl needs them. */
    private static void addMailPreferences(final RequestHeaders headers) {
        // an ID which does not change when the message is moved to another folder
        headers.add("Prefer", "IdType=\"ImmutableId\"");
        headers.add("Prefer", "outlook.body-content-type=\"text\"");
    }

    /**
     * Retrieves a list of members in a chat, processing each member with the provided consumer.
     *
     * @param options A list of query options for the request.
     * @param consumer A consumer to process each ConversationMember object.
     * @param chatId The ID of the chat.
     */
    public void getChatMembers(final List<Object> options, final Consumer<ConversationMember> consumer, final String chatId) {
        final ConversationMemberCollectionResponse response = client.chats().byChatId(chatId).members().get();

        // Handle pagination with odata.nextLink
        paginate(response, ConversationMemberCollectionResponse::getValue,
                nextLink -> client.chats().byChatId(chatId).members().withUrl(nextLink).get(), consumer::accept);
    }

    /**
     * Retrieves the content of a chat message attachment as a string.
     *
     * @param attachment The ChatMessageAttachment to retrieve content from.
     * @return A string containing the content of the attachment.
     */
    public String getAttachmentContent(final ChatMessageAttachment attachment) {
        if (attachment.getContent() != null || StringUtil.isBlank(attachment.getContentUrl())) {
            return StringUtil.EMPTY;
        }
        // https://learn.microsoft.com/en-us/answers/questions/1072289/download-directly-chat-attachment-using-contenturl
        final String id = "u!" + Base64.getUrlEncoder()
                .encodeToString(attachment.getContentUrl().getBytes(CoreLibConstants.CHARSET_UTF_8))
                .replaceFirst("=+$", StringUtil.EMPTY)
                .replace('/', '_')
                .replace('+', '-');
        try (InputStream in = download(() -> client.shares().bySharedDriveItemId(id).driveItem().content().get())) {
            return ComponentUtil.getExtractorFactory()
                    .builder(in, null)
                    .filename(attachment.getName())
                    .maxContentLength(maxContentLength)
                    .extract()
                    .getContent();
        } catch (final Exception e) {
            rethrowTransientDownloadFailure(e);
            if (!ComponentUtil.getFessConfig().isCrawlerIgnoreContentException()) {
                throw new CrawlingAccessException(e);
            }
            if (logger.isDebugEnabled()) {
                logger.warn("Could not get a text.", e);
            } else {
                logger.warn("Could not get a text. {}", e.getMessage());
            }
            return StringUtil.EMPTY;
        }
    }

    /**
     * Attempts to resolve a user principal name (UPN) from a given identifier.
     * If the identifier is already in UPN format (contains '@'), it is returned as-is.
     * Otherwise, it tries to resolve the UPN using a cache to minimize API calls.
     *
     * @param id The identifier to resolve (could be UPN or object ID).
     * @return The resolved UPN, or null if it cannot be resolved.
     */
    public String tryResolveUserPrincipalName(final String id) {
        if (StringUtil.isBlank(id)) {
            return null;
        }
        if (id.indexOf('@') >= 0) {
            return id;
        }
        try {
            return upnCache.get(id).orElse(null);
        } catch (final Exception e) {
            if (logger.isDebugEnabled()) {
                logger.debug("Failed to resolve UPN for id={}", id, e);
            }
            return null;
        }
    }

    /**
     * Thrown by {@link #doResolveUserPrincipalName(String)} and {@link #doResolveGroupName(String)}
     * when a lookup could not be completed because of a transient failure (429/503, or any
     * unexpected error other than an {@link ApiException}) rather than because the id genuinely
     * does not resolve to a principal.
     *
     * <p>It is deliberately thrown rather than returned as {@code null}: {@code upnCache} and
     * {@code groupNameCache} wrap the loader's return value in {@code Optional.ofNullable(...)},
     * and Guava caches that {@code Optional} - including an empty one - for the life of the
     * cache, which has no {@code expireAfterWrite}/{@code refreshAfterWrite}. A {@code null}
     * return here would therefore mark the id as permanently unresolvable for the rest of the
     * crawl even though the failure was transient. Guava does not cache an exception thrown by
     * {@code CacheLoader#load}, so throwing lets the next lookup try Graph again. {@code
     * tryResolveUserPrincipalName} and {@code tryResolveGroupName} already catch every exception
     * from the cache and return {@code null}, so callers outside this class see no behavior
     * change beyond the id being retried on the next document instead of never again.</p>
     */
    private static final class TransientPrincipalLookupException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        TransientPrincipalLookupException(final String message, final Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * Resolves a user principal name (UPN) from a given object ID by querying the Microsoft Graph API.
     * Implements a simple retry mechanism for transient errors like rate limiting (HTTP 429) or service unavailability (HTTP 503).
     *
     * @param objectId The object ID of the user to resolve.
     * @return The resolved UPN, or null if the id does not resolve to a user (for example, 404).
     * @throws TransientPrincipalLookupException if the lookup failed transiently after retrying
     *         once (429/503) or failed with an unexpected error; must not be cached as "unresolved".
     */
    private String doResolveUserPrincipalName(final String objectId) {
        int attempts = 0;
        while (true) {
            attempts++;
            try {
                final User u = client.users().byUserId(objectId).get(rc -> {
                    rc.queryParameters.select = new String[] { "userPrincipalName", "mail", "id" };
                });
                if (u == null) {
                    return null;
                }
                if (StringUtil.isNotBlank(u.getUserPrincipalName())) {
                    return u.getUserPrincipalName();
                }
                if (StringUtil.isNotBlank(u.getMail())) {
                    return u.getMail();
                }
                return null;
            } catch (final ApiException e) {
                final int status = e.getResponseStatusCode();
                if ((status == 429 || status == 503) && attempts == 1) {
                    final long waitMs = parseRetryAfterMillis(e, 2000L, 15000L); // default 2s ~ max 15s
                    if (logger.isDebugEnabled()) {
                        logger.debug("Retrying /users/{} after {} ms due to {}", objectId, waitMs, status, e);
                    }
                    sleepSilently(waitMs);
                    continue;
                }
                if (status == 404) {
                    if (logger.isDebugEnabled()) {
                        logger.debug("User not found for id={}", objectId, e);
                    }
                    return null;
                }
                if (status == 429 || status == 503) {
                    // The retry above was already used and also failed. Still transient, not
                    // "not found" - do not let it be cached as permanently unresolved.
                    logger.warn("Failed to resolve UPN for id={} after retry (status={})", objectId, status, e);
                    throw new TransientPrincipalLookupException("Failed to resolve UPN for id=" + objectId, e);
                }
                logger.warn("Failed to resolve UPN for id={} (status={})", objectId, status, e);
                return null;
            } catch (final Exception ex) {
                // An unexpected, non-ApiException error is not evidence that objectId fails to
                // resolve to a user either; treat it the same as a transient failure.
                logger.warn("Failed to resolve UPN for id={}", objectId, ex);
                throw new TransientPrincipalLookupException("Failed to resolve UPN for id=" + objectId, ex);
            }
        }
    }

    /**
       * Attempts to resolve a group name from a given identifier.
       * If the identifier is already in email format (contains '@'), it is returned as-is.
       * Otherwise, it tries to resolve the group name using a cache to minimize API calls.
       *
       * @param id The identifier to resolve (could be email or object ID).
       * @return The resolved group name, or null if it cannot be resolved.
       */
    public String tryResolveGroupName(final String id) {
        if (StringUtil.isBlank(id)) {
            return null;
        }
        if (id.indexOf('@') >= 0) {
            return id;
        }
        try {
            return groupNameCache.get(id).orElse(null);
        } catch (final Exception e) {
            if (logger.isDebugEnabled()) {
                logger.debug("Failed to resolve group name for id={}", id, e);
            }
            return null;
        }
    }

    /**
     * Resolves a group name from a given object ID by querying the Microsoft Graph API.
     *
     * @param objectId The object ID of the group to resolve.
     * @return The resolved group name, or null if the id does not resolve to a group (for
     *         example, 404).
     * @throws TransientPrincipalLookupException if the lookup failed transiently (429/503) or
     *         with an unexpected error; must not be cached as "unresolved". Unlike {@link
     *         #doResolveUserPrincipalName(String)} this method does not itself retry.
     */
    private String doResolveGroupName(final String objectId) {
        try {
            final Group g = client.groups().byGroupId(objectId).get(rc -> {
                rc.queryParameters.select = new String[] { "id", "displayName", "mail", "mailNickname" };
            });
            if (g == null) {
                return null;
            }
            if (StringUtil.isNotBlank(g.getMail())) {
                return g.getMail();
            }
            if (StringUtil.isNotBlank(g.getMailNickname())) {
                return g.getMailNickname();
            }
            if (StringUtil.isNotBlank(g.getDisplayName())) {
                return g.getDisplayName();
            }
            return null;
        } catch (final ApiException e) {
            final int status = e.getResponseStatusCode();
            if (status == 404) {
                return null;
            }
            if (status == 429 || status == 503) {
                // Transient (throttling/service unavailable), not "id does not resolve to a
                // group" - do not let it be cached as permanently unresolved.
                logger.warn("Failed to resolve group name for id={} (status={})", objectId, status, e);
                throw new TransientPrincipalLookupException("Failed to resolve group name for id=" + objectId, e);
            }
            logger.warn("Failed to resolve group name for id={}", objectId, e);
            return null;
        } catch (final Exception e) {
            // An unexpected, non-ApiException error is not evidence that objectId fails to
            // resolve to a group either; treat it the same as a transient failure.
            logger.warn("Failed to resolve group name for id={}", objectId, e);
            throw new TransientPrincipalLookupException("Failed to resolve group name for id=" + objectId, e);
        }
    }

    private long parseRetryAfterMillis(final ApiException e, final long minMs, final long maxMs) {
        try {
            final ResponseHeaders headers = e.getResponseHeaders();
            if (headers != null) {
                final Set<String> values = headers.get("Retry-After");
                if (values != null && !values.isEmpty()) {
                    final String v = values.stream().findFirst().orElse(StringUtil.EMPTY).trim();
                    if (v.matches("\\d+")) {
                        final long ms = Long.parseLong(v) * 1000L;
                        return Math.min(Math.max(ms, minMs), maxMs);
                    }
                    final long epochMs = java.time.ZonedDateTime.parse(v, java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME)
                            .toInstant()
                            .toEpochMilli();
                    final long delta = epochMs - System.currentTimeMillis();
                    return Math.min(Math.max(delta, minMs), maxMs);
                }
            }
        } catch (final Exception ignore) {
            // ignore
        }
        return minMs;
    }

    private void sleepSilently(final long ms) {
        try {
            Thread.sleep(ms);
        } catch (final InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Retrieves all pages in a SharePoint site.
     *
     * @param siteId The ID of the SharePoint site
     * @param consumer Consumer to process each page
     */
    public void getSitePages(final String siteId, final Consumer<BaseSitePage> consumer) {
        final SitePageCollectionResponse response = client.sites().bySiteId(siteId).pages().graphSitePage().get();

        paginate(response, SitePageCollectionResponse::getValue,
                nextLink -> nextPage(() -> client.sites().bySiteId(siteId).pages().graphSitePage().withUrl(nextLink).get()),
                consumer::accept);
    }

    /**
     * Retrieves a specific page with full content including canvasLayout.
     *
     * <p>A failed request is thrown to the caller: the page without its canvas layout is not a substitute.</p>
     *
     * @param siteId The ID of the SharePoint site
     * @param pageId The ID of the page
     * @return BaseSitePage with full content; the canvasLayout is null when the page has none
     */
    public BaseSitePage getPageWithContent(final String siteId, final String pageId) {
        // Retrieve page with expanded canvasLayout
        return client.sites().bySiteId(siteId).pages().byBaseSitePageId(pageId).graphSitePage().get(requestConfiguration -> {
            requestConfiguration.queryParameters.expand = new String[] { "canvasLayout" };
        });
    }

    /**
     * Walks a Graph collection response through its {@code @odata.nextLink} chain, handing each
     * item to {@code consumer}.
     *
     * <p>{@code valueFn} is required because {@code getOdataNextLink()} is declared on
     * {@link BaseCollectionPaginationCountResponse} but {@code getValue()} is not: each concrete
     * {@code XxxCollectionResponse} re-declares it independently with its own return type and no
     * common interface exposes it. Every call site therefore supplies {@code Xxx::getValue}
     * explicitly. Reflection would work but would trade a compile-time guarantee for a runtime
     * one in code that carries ACLs.</p>
     *
     * <p>Package-private and static: it is pure, it is not part of any subclassing surface, and
     * the tests in this package call it directly.</p>
     *
     * @param <T> the element type of one page
     * @param <R> the concrete collection response type
     * @param first the first page, which may be null
     * @param valueFn reads one page's items, normally {@code Xxx::getValue}
     * @param nextFn fetches the page at the given {@code @odata.nextLink} URL
     * @param consumer receives every item of every page, in page order
     */
    static <T, R extends BaseCollectionPaginationCountResponse> void paginate(final R first,
            final java.util.function.Function<R, java.util.List<T>> valueFn, final java.util.function.Function<String, R> nextFn,
            final java.util.function.Consumer<T> consumer) {
        R response = first;
        while (response != null && valueFn.apply(response) != null) {
            valueFn.apply(response).forEach(consumer::accept);

            final String nextLink = response.getOdataNextLink();
            if (nextLink == null || nextLink.isEmpty()) {
                break;
            }
            response = nextFn.apply(nextLink);
        }
    }
}
