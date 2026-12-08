package es.ulpgc.bigdata.searchengine.text;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TextTest {

    @Test
    void splitsHeaderAndBody() throws Exception {
        String text = "Title: X\r\n*** START OF THE PROJECT GUTENBERG EBOOK X ***\r\n\r\nHello\r\n"
                + "*** END OF THE PROJECT GUTENBERG EBOOK X ***\r\nfooter";
        BookSplitter.Parts parts = BookSplitter.split(text);
        assertEquals("Title: X", parts.header());
        assertEquals("Hello", parts.body());
    }

    @Test
    void rejectsBooksWithoutMarkers() {
        assertThrows(BookSplitter.NoMarkersException.class, () -> BookSplitter.split("just text"));
    }

    @Test
    void decodeRemovesBom() {
        assertEquals("hi", BookSplitter.decode(new byte[]{(byte) 0xEF, (byte) 0xBB, (byte) 0xBF, 'h', 'i'}));
    }

    @Test
    void tokenizerFollowsStageOneRules() {
        assertEquals(List.of("whale", "whale", "tale", "café", "au", "lait", "δέλτα"),
                Tokenizer.tokenize("The Whale! a whale's TALE, café-au-lait 1851 x Δέλτα"));
        assertEquals(List.of("𝔄𝔅"), Tokenizer.tokenize("𝔄𝔅 𝔄"));
        assertEquals(Map.of("sea", 2, "ship", 1), Tokenizer.termFrequencies("sea sea ship the"));
    }

    @Test
    void parsesHeader() {
        String header = """
                Title: Pride and Prejudice

                Author: Jane Austen

                Release date: June 1, 1998 [eBook #1342]
                                Most recently updated: October 29, 2024

                Language: English

                Original publication: London: T. Egerton, 1813""";
        assertEquals(new BookMetadata("Pride and Prejudice", "Jane Austen", "en", 1813, 1998),
                MetadataParser.parse(header));
    }

    @Test
    void continuationLinesAndUnknownLanguage() {
        BookMetadata m = MetadataParser.parse("Title: A\n  B\n\nAuthor: One\n   Two\n\nLanguage: Klingon");
        assertEquals("A B", m.title());
        assertEquals("One; Two", m.author());
        assertNull(m.language());
        assertNull(m.year());
    }
}
