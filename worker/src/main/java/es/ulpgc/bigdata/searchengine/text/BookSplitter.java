package es.ulpgc.bigdata.searchengine.text;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/** Splits header and body using the START/END markers (same rules as in stage 1). */
public final class BookSplitter {
    private static final Pattern START = Pattern.compile(
            "\\*\\*\\*[ \\t]*START OF (THE|THIS) PROJECT GUTENBERG E-?BOOK", Pattern.CASE_INSENSITIVE);
    private static final Pattern END = Pattern.compile(
            "\\*\\*\\*[ \\t]*END OF (THE|THIS) PROJECT GUTENBERG E-?BOOK", Pattern.CASE_INSENSITIVE);

    public record Parts(String header, String body) {}

    public static class NoMarkersException extends Exception {
        public NoMarkersException() {
            super("no_markers");
        }
    }

    private BookSplitter() {}

    public static String decode(byte[] raw) {
        try {
            String text = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPLACE)
                    .onUnmappableCharacter(CodingErrorAction.REPLACE)
                    .decode(ByteBuffer.wrap(raw)).toString();
            return text.startsWith("﻿") ? text.substring(1) : text;
        } catch (CharacterCodingException e) {
            throw new IllegalStateException(e); // shouldn't happen with REPLACE
        }
    }

    public static Parts split(String text) throws NoMarkersException {
        text = text.replace("\r\n", "\n").replace('\r', '\n');
        int startLineBegin = -1, startLineEnd = -1, endOffset = -1;
        int pos = 0;
        while (pos <= text.length()) {
            int nl = text.indexOf('\n', pos);
            int lineEnd = nl < 0 ? text.length() : nl;
            String line = text.substring(pos, lineEnd);
            if (startLineBegin < 0) {
                if (START.matcher(line).lookingAt()) {
                    startLineBegin = pos;
                    startLineEnd = lineEnd;
                }
            } else if (END.matcher(line).lookingAt()) {
                endOffset = pos;
                break;
            }
            if (nl < 0) break;
            pos = nl + 1;
        }
        if (startLineBegin < 0 || endOffset < 0) throw new NoMarkersException();
        String header = text.substring(0, startLineBegin);
        String body = text.substring(Math.min(startLineEnd + 1, endOffset), endOffset);
        return new Parts(trimAscii(header), trimAscii(body));
    }

    /** ASCII whitespace only; String.strip() would also remove Unicode spaces. */
    public static String trimAscii(String s) {
        int start = 0, end = s.length();
        while (start < end && isAsciiSpace(s.charAt(start))) start++;
        while (end > start && isAsciiSpace(s.charAt(end - 1))) end--;
        return s.substring(start, end);
    }

    private static boolean isAsciiSpace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\u000B';
    }
}
