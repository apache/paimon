/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.rest;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.rest.auth.RESTAuthFunction;
import org.apache.paimon.rest.auth.RESTAuthParameter;
import org.apache.paimon.rest.exceptions.RESTException;
import org.apache.paimon.rest.interceptor.LoggingInterceptor;
import org.apache.paimon.rest.responses.ConfigResponse;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.utils.SensitiveConfigUtils;
import org.apache.paimon.utils.StringUtils;

import org.apache.paimon.shade.guava30.com.google.common.io.CharStreams;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.apache.hc.client5.http.classic.methods.HttpDelete;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.http.io.entity.BufferedHttpEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.http.protocol.HttpContext;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import static org.apache.paimon.rest.HttpClientUtils.DEFAULT_HTTP_CLIENT;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Apache HTTP client for REST catalog. */
public class HttpClient implements RESTClient {

    enum RequestMode {
        DEFAULT,
        /** Preserve the original configuration for checking explicit server declarations. */
        CONFIG,
        /** Require a direct 200 response with a value and trust the HTTP status. */
        STRICT
    }

    /** Request-local information for operations that need to verify a successful response. */
    static final class Response<T> {
        final T value;
        final int status;
        final String requestId;
        @Nullable final String configBody;

        private Response(T value, int status, String requestId, @Nullable String configBody) {
            this.value = value;
            this.status = status;
            this.requestId = requestId;
            this.configBody = configBody;
        }
    }

    private final String uri;

    private ErrorHandler errorHandler;

    public HttpClient(String uri) {
        this.uri = normalizeUri(uri);
        this.errorHandler = DefaultErrorHandler.getInstance();
    }

    @Override
    public <T extends RESTResponse> T get(
            String path, Class<T> responseType, RESTAuthFunction restAuthFunction) {
        return getWithMode(path, responseType, restAuthFunction, RequestMode.DEFAULT).value;
    }

    <T extends RESTResponse> Response<T> getWithMode(
            String path,
            Class<T> responseType,
            RESTAuthFunction restAuthFunction,
            RequestMode mode) {
        Header[] authHeaders = getHeaders(path, "GET", "", restAuthFunction);
        HttpGet httpGet = HttpClientUtils.newHttpGet(getRequestUrl(path, null));
        httpGet.setHeaders(authHeaders);
        return exec(httpGet, responseType, null, mode);
    }

    @Override
    public <T extends RESTResponse> T get(
            String path,
            Map<String, String> queryParams,
            Class<T> responseType,
            RESTAuthFunction restAuthFunction) {
        return get(path, queryParams, responseType, restAuthFunction, RequestMode.DEFAULT).value;
    }

    Response<ConfigResponse> getConfig(
            Map<String, String> queryParams, RESTAuthFunction restAuthFunction) {
        return get(
                ResourcePaths.config(),
                queryParams,
                ConfigResponse.class,
                restAuthFunction,
                RequestMode.CONFIG);
    }

    private <T extends RESTResponse> Response<T> get(
            String path,
            Map<String, String> queryParams,
            Class<T> responseType,
            RESTAuthFunction restAuthFunction,
            RequestMode mode) {
        Header[] authHeaders = getHeaders(path, queryParams, "GET", "", restAuthFunction);
        HttpGet httpGet = HttpClientUtils.newHttpGet(getRequestUrl(path, queryParams));
        httpGet.setHeaders(authHeaders);
        return exec(httpGet, responseType, null, mode);
    }

    @Override
    public <T extends RESTResponse> T post(
            String path, RESTRequest body, RESTAuthFunction restAuthFunction) {
        return post(path, body, null, restAuthFunction);
    }

    @Override
    public <T extends RESTResponse> T post(
            String path,
            RESTRequest body,
            Class<T> responseType,
            RESTAuthFunction restAuthFunction) {
        return post(path, body, responseType, restAuthFunction, RequestMode.DEFAULT).value;
    }

    <T extends RESTResponse> Response<T> post(
            String path,
            RESTRequest body,
            Class<T> responseType,
            RESTAuthFunction restAuthFunction,
            RequestMode mode) {
        checkArgument(
                !(body instanceof RequiresResponseValidation)
                        || (mode == RequestMode.STRICT && responseType != null),
                "Use the corresponding RESTApi operation to validate this POST's response.");
        HttpPost httpPost = HttpClientUtils.newHttpPost(getRequestUrl(path, null));
        String encodedBody = RESTUtil.encodedBody(body);
        if (encodedBody != null) {
            httpPost.setEntity(new StringEntity(encodedBody, ContentType.APPLICATION_JSON));
        }
        Header[] authHeaders = getHeaders(path, "POST", encodedBody, restAuthFunction);
        httpPost.setHeaders(authHeaders);
        // Suppress status-based retries for a POST the server cannot absorb twice.
        return exec(
                httpPost,
                responseType,
                body != null && !body.isRetrySafe()
                        ? ExponentialHttpRequestRetryStrategy.retryUnsafeContext()
                        : null,
                mode);
    }

    @Override
    public <T extends RESTResponse> T delete(String path, RESTAuthFunction restAuthFunction) {
        return delete(path, null, restAuthFunction);
    }

    @Override
    public <T extends RESTResponse> T delete(
            String path, RESTRequest body, RESTAuthFunction restAuthFunction) {
        HttpDelete httpDelete = HttpClientUtils.newHttpDelete(getRequestUrl(path, null));
        String encodedBody = RESTUtil.encodedBody(body);
        if (encodedBody != null) {
            httpDelete.setEntity(new StringEntity(encodedBody, ContentType.APPLICATION_JSON));
        }
        Header[] authHeaders = getHeaders(path, "DELETE", encodedBody, restAuthFunction);
        httpDelete.setHeaders(authHeaders);
        return this.<T>exec(httpDelete, null, null, RequestMode.DEFAULT).value;
    }

    @VisibleForTesting
    void setErrorHandler(ErrorHandler errorHandler) {
        this.errorHandler = errorHandler;
    }

    private <T extends RESTResponse> Response<T> exec(
            HttpUriRequestBase request,
            Class<T> responseType,
            @Nullable HttpContext context,
            RequestMode mode) {
        if (mode == RequestMode.STRICT) {
            // Redirects can replay a write or read a same-named resource in another catalog.
            HttpClientUtils.disableRedirects(request);
        }
        boolean strictPost = mode == RequestMode.STRICT && request instanceof HttpPost;
        try {
            HttpClientResponseHandler<Response<T>> handler =
                    response -> {
                        int status = response.getCode();
                        boolean successful =
                                mode == RequestMode.STRICT
                                        ? status == HttpStatus.SC_OK
                                        : RESTUtil.isSuccessful(response);
                        boolean unknownOnFailure = strictPost && mayHaveCommitted(status);
                        String requestId =
                                mode == RequestMode.DEFAULT && successful
                                        ? LoggingInterceptor.DEFAULT_REQUEST_ID
                                        : extractRequestId(response);
                        String responseBodyStr;
                        String configBody = null;
                        HttpEntity entity = response.getEntity();
                        try {
                            if (mode == RequestMode.STRICT && entity != null) {
                                responseBodyStr = readUtf8(entity);
                            } else if (mode == RequestMode.CONFIG && successful && entity != null) {
                                // Keep the declared charset for the shared options. Verify resource
                                // routing independently against the same bytes decoded as UTF-8.
                                HttpEntity buffered = new BufferedHttpEntity(entity);
                                responseBodyStr =
                                        EntityUtils.toString(buffered, StandardCharsets.UTF_8);
                                configBody = readConfig(buffered);
                            } else {
                                responseBodyStr = RESTUtil.extractResponseBodyAsString(response);
                            }
                        } catch (IOException failure) {
                            if (mode == RequestMode.DEFAULT) {
                                throw failure;
                            }
                            String message =
                                    "Failed to read "
                                            + (mode == RequestMode.STRICT ? "UTF-8 " : "")
                                            + "response body for "
                                            + request.getMethod()
                                            + " (HTTP "
                                            + status
                                            + ").";
                            if (mode == RequestMode.STRICT && !successful) {
                                String detail = withWriteOutcome(message, unknownOnFailure);
                                errorHandler.accept(
                                        new ErrorResponse("", "", detail, status), requestId);
                            }
                            throw invalidResponse(message, requestId, unknownOnFailure);
                        }
                        if (!successful) {
                            ErrorResponse error = parseError(responseBodyStr, status, mode);
                            errorHandler.accept(
                                    buildErrorResponse(error, status, unknownOnFailure), requestId);
                        }
                        if (responseType != null && responseBodyStr != null) {
                            try {
                                T value = decode(responseBodyStr, responseType, mode);
                                if (mode == RequestMode.STRICT && value == null) {
                                    throw invalidResponse(
                                            "Expected a non-null REST response.",
                                            requestId,
                                            unknownOnFailure);
                                }
                                return new Response<>(value, status, requestId, configBody);
                            } catch (JsonProcessingException e) {
                                // Do not surface the body or Jackson's source snippet: a
                                // successful response (e.g. a token response) may contain
                                // credentials. Report only the target type.
                                throw invalidResponse(
                                        "Failed to parse REST response into "
                                                + responseType.getName(),
                                        requestId,
                                        unknownOnFailure);
                            }
                        } else if (responseType == null) {
                            return new Response<>(null, status, requestId, null);
                        } else {
                            throw invalidResponse(
                                    "response body is null.", requestId, unknownOnFailure);
                        }
                    };
            return context == null
                    ? DEFAULT_HTTP_CLIENT.execute(request, handler)
                    : DEFAULT_HTTP_CLIENT.execute(request, context, handler);
        } catch (IOException e) {
            // No cause: a redirect/protocol error message can echo the target URL (a signed URL).
            if (strictPost) {
                throw invalidResponse(
                        "Error occurred while processing POST request.",
                        LoggingInterceptor.DEFAULT_REQUEST_ID,
                        true);
            }
            throw new RESTException(
                    "Error occurred while processing %s request", request.getMethod());
        }
    }

    private static boolean mayHaveCommitted(int status) {
        // A gateway can return an error after the server has committed the write.
        return (status >= HttpStatus.SC_SUCCESS && status < HttpStatus.SC_REDIRECTION)
                || status == HttpStatus.SC_TOO_MANY_REQUESTS
                || status == HttpStatus.SC_INTERNAL_SERVER_ERROR
                || status == HttpStatus.SC_BAD_GATEWAY
                || status == HttpStatus.SC_SERVICE_UNAVAILABLE
                || status == HttpStatus.SC_GATEWAY_TIMEOUT;
    }

    private static String withWriteOutcome(String message, boolean unknown) {
        return unknown ? message + " The outcome of the write is unknown." : message;
    }

    static RESTException invalidResponse(String message, String requestId, boolean unknown) {
        message = withWriteOutcome(message, unknown);
        return LoggingInterceptor.DEFAULT_REQUEST_ID.equals(requestId)
                ? new RESTException("%s", message)
                : new RESTException("%s requestId:%s", message, requestId);
    }

    void checkServiceRoot() {
        checkArgument(
                uri.indexOf('?') < 0 && uri.indexOf('#') < 0,
                "Resource service URI must not contain a query or fragment.");
    }

    private String normalizeUri(String rawUri) {
        if (StringUtils.isEmpty(rawUri)) {
            throw new IllegalArgumentException("uri is empty which must be defined.");
        }

        String normalized =
                rawUri.endsWith("/") ? rawUri.substring(0, rawUri.length() - 1) : rawUri;

        if (!normalized.startsWith("http://") && !normalized.startsWith("https://")) {
            normalized = String.format("http://%s", normalized);
        }

        return normalized;
    }

    @VisibleForTesting
    protected String getRequestUrl(String path, Map<String, String> queryParams) {
        String fullPath = StringUtils.isNullOrWhitespaceOnly(path) ? uri : uri + path;
        return RESTUtil.buildRequestUrl(fullPath, queryParams);
    }

    @VisibleForTesting
    public String uri() {
        return uri;
    }

    private static String extractRequestId(ClassicHttpResponse response) {
        Header header = response.getFirstHeader(LoggingInterceptor.REQUEST_ID_KEY);
        if (header != null && header.getValue() != null) {
            return header.getValue();
        }

        // look for any header containing "request-id"
        return Arrays.stream(response.getHeaders())
                .filter(
                        h ->
                                h.getName() != null
                                        && h.getName()
                                                .toLowerCase(Locale.ROOT)
                                                .contains("request-id"))
                .map(Header::getValue)
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(LoggingInterceptor.DEFAULT_REQUEST_ID);
    }

    private static Header[] getHeaders(
            String path,
            String method,
            String data,
            Function<RESTAuthParameter, Map<String, String>> headerFunction) {
        return getHeaders(path, Collections.emptyMap(), method, data, headerFunction);
    }

    private static Header[] getHeaders(
            String path,
            Map<String, String> queryParams,
            String method,
            String data,
            Function<RESTAuthParameter, Map<String, String>> headerFunction) {
        if (headerFunction == null) {
            return new Header[0];
        }
        RESTAuthParameter restAuthParameter =
                new RESTAuthParameter(path, queryParams, method, data);
        Map<String, String> headers = headerFunction.apply(restAuthParameter);
        return headers.entrySet().stream()
                .map(entry -> new BasicHeader(entry.getKey(), entry.getValue()))
                .toArray(Header[]::new);
    }

    @Nullable
    private static String readConfig(HttpEntity buffered) throws IOException {
        try {
            return readUtf8(buffered);
        } catch (CharacterCodingException malformed) {
            // The legacy string binding alone cannot establish the resource prefix or a
            // case-insensitive name matching guarantee.
            return null;
        }
    }

    private static String readUtf8(HttpEntity entity) throws IOException {
        // Read the decompressed JSON as UTF-8 regardless of any conflicting charset parameter.
        // A decoder reports malformed input instead of silently substituting a different URI.
        try (InputStreamReader reader =
                new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8.newDecoder())) {
            return CharStreams.toString(reader);
        }
    }

    private static <T> T decode(String body, Class<T> type, RequestMode mode)
            throws JsonProcessingException {
        if (mode != RequestMode.STRICT) {
            return RESTApi.fromJson(body, type);
        }
        // Check the original message before a tree can discard duplicate fields.
        return RESTApi.OBJECT_MAPPER
                .readerFor(type)
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .readValue(body);
    }

    @Nullable
    private static ErrorResponse parseError(@Nullable String body, int status, RequestMode mode) {
        try {
            if (mode != RequestMode.STRICT) {
                // Keep the existing handling of missing entities for ordinary requests.
                return RESTApi.fromJson(body, ErrorResponse.class);
            }
            if (body == null) {
                return null;
            }
            // ErrorResponse can serialize an absent code as null. Never coerce a discriminator
            // or use one from an error whose code contradicts the HTTP status.
            JsonNode node = decode(body, JsonNode.class, mode);
            JsonNode code = node.get("code");
            if (!node.isObject()
                    || (node.hasNonNull("resourceType") && !node.get("resourceType").isTextual())
                    || (node.hasNonNull("resourceName") && !node.get("resourceName").isTextual())
                    || (code != null
                            && !code.isNull()
                            && (!code.isInt() || code.intValue() != status))) {
                return null;
            }
            // A server message may repeat a submitted file URI or a redirect target.
            return new ErrorResponse(
                    node.path("resourceType").textValue(),
                    node.path("resourceName").textValue(),
                    "HTTP " + status,
                    status);
        } catch (JsonProcessingException ignored) {
            return null;
        }
    }

    private static ErrorResponse buildErrorResponse(
            ErrorResponse error, int errorCode, boolean unknownOnFailure) {
        String resourceType =
                (error != null && error.getResourceType() != null) ? error.getResourceType() : "";
        String resourceName =
                (error != null && error.getResourceName() != null) ? error.getResourceName() : "";
        int code = (error != null && error.getCode() != null) ? error.getCode() : errorCode;
        String message;
        if (error != null && error.getMessage() != null && !error.getMessage().isEmpty()) {
            // A parsed message may still embed secrets (e.g. "password=..."); redact it.
            message = SensitiveConfigUtils.redactText(error.getMessage());
        } else if (error == null) {
            // The body could not be parsed; it is arbitrary and is not echoed (may hold secrets).
            message = "Unparseable error response body (HTTP " + code + ").";
        } else {
            // Parsed as an ErrorResponse but with no message.
            message = "Empty error message (HTTP " + code + ").";
        }
        return new ErrorResponse(
                resourceType, resourceName, withWriteOutcome(message, unknownOnFailure), code);
    }
}
