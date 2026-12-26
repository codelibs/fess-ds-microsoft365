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

/**
 * Thrown when a page after the first one of a listing could not be read. What was listed so far is incomplete,
 * so the listing is not to be skipped whatever the status of the answer was.
 */
public class NextPageException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    NextPageException(final Throwable cause) {
        super("Failed to read the next page.", cause);
    }
}
