package fr.sorbonne_u.cps.pubsub.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Hashtable;

import org.junit.jupiter.api.Test;

import fr.sorbonne_u.cps.pubsub.exceptions.UnknownPropertyException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.system.Message;

public class MessageTest {

    // état initial
    @Test
    void testInitialState() {
        Instant now = Instant.now();
        Message m = new Message("payload", now);

        assertEquals("payload", m.getPayload());
        m.setPayload(null);
        assertEquals(now, m.getTimeStamp());
        assertEquals(0, m.getProperties().length);
    }

    // ajout + lecture de propriété
    @Test
    void testPutAndGetProperty() throws Exception {
        Message m = new Message(null, Instant.now());
        m.putProperty("key", 42);

        assertTrue(m.propertyExists("key"));
        assertEquals(42, m.getPropertyValue("key"));
    }

    // accès propriété inconnue
    @Test
    void testGetUnknownPropertyThrowsException() {
        Message m = new Message(null, Instant.now());

        assertThrows(UnknownPropertyException.class,
                () -> m.getPropertyValue("unknown"));
    }

    // suppression d'une propriété
    @Test
    void testRemoveProperty() throws Exception {
        Message m = new Message(null, Instant.now());
        m.putProperty("x", 10);

        m.removeProperty("x");

        assertFalse(m.propertyExists("x"));
    }

    // suppression d'une propriété inconnue
    @Test
    void testRemoveUnknownPropertyThrowsException() {
        Message m = new Message(null, Instant.now());

        assertThrows(UnknownPropertyException.class,
                () -> m.removeProperty("x"));
    }

    // on teste ici la copie profonde
    @Test
    void testCopyIndependence() throws Exception {
        Message original = new Message("data", Instant.now());
        original.putProperty("a", 1);

        MessageI copy = original.copy();
        copy.putProperty("a", 2);

        assertEquals(1, original.getPropertyValue("a"));
        assertEquals(2, copy.getPropertyValue("a"));
    }

    // on teste le constructeur avec Hashtable
    @Test
    void testConstructorWithProperties() throws Exception {
        Hashtable<String, Object> props = new Hashtable<>();
        props.put("x", 5);

        Message m = new Message("payload", (Hashtable) props, Instant.now());

        assertEquals(5, m.getPropertyValue("x"));
    }
}
