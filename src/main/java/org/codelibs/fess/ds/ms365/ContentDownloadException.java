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

import org.codelibs.fess.crawler.exception.CrawlingAccessException;

/**
 * Thrown when the content of a document could not be downloaded, as opposed to content whose text could
 * not be extracted. The document must not be indexed, because its content would replace the indexed one.
 */
public class ContentDownloadException extends CrawlingAccessException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates a new exception.
     *
     * @param cause the failed download
     */
    public ContentDownloadException(final Throwable cause) {
        super("Failed to download the content.", cause);
    }
}
