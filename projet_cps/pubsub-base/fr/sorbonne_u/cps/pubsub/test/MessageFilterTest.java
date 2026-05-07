package fr.sorbonne_u.cps.pubsub.test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.PropertiesFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.PropertyFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.TimeFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI.ValueFilterI;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.cps.pubsub.system.MessageFilter;

/**
 * The class <code>MessageFilterTest</code> documents the role played by this type
 * in the CPS component-based publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 * <p>This type is part of the documented project sources and follows the
 * contract-oriented documentation style used by the provided interfaces.</p>
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
public class MessageFilterTest {

    // ===== SCÉNARIO 1 : EqualsValueFilter =====
    /**
     * Execute the <code>testEqualsValueFilter</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testEqualsValueFilter() {
        ValueFilterI f = new MessageFilter.EqualsValueFilter(10);

        assertTrue(f.match(10));
        assertFalse(f.match(5));
        assertFalse(f.match(null));
    }

    // ComparableValueFilter
    /**
     * Execute the <code>testComparableGreaterOrEqual</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testComparableGreaterOrEqual() {
        ValueFilterI f =
                new MessageFilter.ComparableValueFilter<>(
                        10,
                        MessageFilter.ComparableValueFilter.Operator.GREATER_OR_EQUAL);

        assertTrue(f.match(10));
        assertTrue(f.match(20));
        assertFalse(f.match(5));
    }

    // PropertyFilter
    /**
     * Execute the <code>testPropertyFilterMatch</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testPropertyFilterMatch() {
        Message m = new Message(null, Instant.now());
        m.putProperty("x", 5);

        PropertyFilterI pf =
                new MessageFilter.PropertyFilter(
                        "x",
                        new MessageFilter.EqualsValueFilter(5));

        assertTrue(pf.match(m.getProperties()[0]));
    }

 // PropertiesFilter (multi-valeurs)
    /**
     * Execute the <code>testPropertiesFilterMissingProperty</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testPropertiesFilterMissingProperty() {

        MessageFilter enclosing = new MessageFilter(null, null, null);

        MessageFilter.MultiValuesFilter mvf =
                enclosing.new MultiValuesFilter("a", "b") {
                    @Override
                    public boolean match(Serializable... values) {
                        return true;
                    }
                };

        PropertiesFilterI pf = new MessageFilter.PropertiesFilter(mvf);

        Message m = new Message(null, Instant.now());
        m.putProperty("a", 1);

        assertFalse(pf.match(m.getProperties()));
    }


    // TimeFilter
    /**
     * Execute the <code>testIntervalTimeFilter</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testIntervalTimeFilter() {
        Instant start = Instant.now();
        Instant end = start.plusSeconds(10);

        TimeFilterI tf = new MessageFilter.IntervalTimeFilter(start, end);

        assertTrue(tf.match(start));
        assertTrue(tf.match(start.plusSeconds(5)));
        assertFalse(tf.match(start.minusSeconds(1)));
        assertFalse(tf.match(end.plusSeconds(1)));
    }

    // MessageFilter filtre accepté
    /**
     * Execute the <code>testMessageFilterMatchAll</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testMessageFilterMatchAll() {
        Message m = new Message(null, Instant.now());
        m.putProperty("x", 10);

        MessageFilter filter = new MessageFilter(
                new PropertyFilterI[]{
                        new MessageFilter.PropertyFilter(
                                "x",
                                new MessageFilter.EqualsValueFilter(10))
                },
                null,
                null
        );

        assertTrue(filter.match(m));
    }

    // MessageFilter filtre rejeté
    /**
     * Execute the <code>testMessageFilterReject</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testMessageFilterReject() {
        Message m = new Message(null, Instant.now());
        m.putProperty("x", 5);

        MessageFilter filter = new MessageFilter(
                new PropertyFilterI[]{
                        new MessageFilter.PropertyFilter(
                                "x",
                                new MessageFilter.EqualsValueFilter(10))
                },
                null,
                null
        );

        assertFalse(filter.match(m));
    }

    // filtres null (joker total)
    /**
     * Execute the <code>testMessageFilterWithAllNullFilters</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testMessageFilterWithAllNullFilters() {
        Message m = new Message(null, Instant.now());

        MessageFilter filter = new MessageFilter(null, null, null);

        assertTrue(filter.match(m));
    }
    
    // Le reste des test c'est pour avoir une couverture totale de la classe MessageFilter
    
    
    /**
     * Execute the <code>testComparableValueFilterAllOperators</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testComparableValueFilterAllOperators() {
        ValueFilterI lt =
            new MessageFilter.ComparableValueFilter<>(
                10, MessageFilter.ComparableValueFilter.Operator.LESS_THAN);

        ValueFilterI le =
            new MessageFilter.ComparableValueFilter<>(
                10, MessageFilter.ComparableValueFilter.Operator.LESS_OR_EQUAL);

        ValueFilterI gt =
            new MessageFilter.ComparableValueFilter<>(
                10, MessageFilter.ComparableValueFilter.Operator.GREATER_THAN);

        ValueFilterI ge =
            new MessageFilter.ComparableValueFilter<>(
                10, MessageFilter.ComparableValueFilter.Operator.GREATER_OR_EQUAL);


        assertTrue(lt.match(5));
        assertFalse(lt.match(10));

        assertTrue(le.match(10));
        assertFalse(le.match(20));

        assertTrue(gt.match(20));
        assertFalse(gt.match(10));

        assertTrue(ge.match(10));
        assertFalse(ge.match(5));
                
        assertFalse(lt.match(null));     
     }
    
    
    /**
     * Execute the <code>testPropertyFilterMatchTrueAndFalse</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testPropertyFilterMatchTrueAndFalse() {
        Message m = new Message(null, Instant.now());
        m.putProperty("x", 10);

        PropertyFilterI pf =
            new MessageFilter.PropertyFilter(
                "x",
                new MessageFilter.EqualsValueFilter(10));

        PropertyFilterI pfFail =
            new MessageFilter.PropertyFilter(
                "x",
                new MessageFilter.EqualsValueFilter(5));

        assertTrue(pf.match(m.getProperties()[0]));
        assertFalse(pfFail.match(m.getProperties()[0]));
    }

    /**
     * Execute the <code>testAnyValueFilterAlwaysTrue</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testAnyValueFilterAlwaysTrue() {
        ValueFilterI f = new MessageFilter.AnyValueFilter();

        assertTrue(f.match(null));
        assertTrue(f.match(123));
        assertTrue(f.match("test"));
    }

    /**
     * Execute the <code>testPropertiesFilterFinalMatchLine</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testPropertiesFilterFinalMatchLine() {

        MessageFilter enclosing = new MessageFilter(null, null, null);

        MessageFilter.MultiValuesFilter mvf =
            enclosing.new MultiValuesFilter("a", "b") {
                @Override
                public boolean match(Serializable... values) {
                    return values[0].equals(1) && values[1].equals(2);
                }
            };

        PropertiesFilterI pf = new MessageFilter.PropertiesFilter(mvf);

        Message m = new Message(null, Instant.now());
        m.putProperty("a", 1);
        m.putProperty("b", 2);

        assertTrue(pf.match(m.getProperties()));
    }
    
    /**
     * Execute the <code>testAfterTimeFilterBranches</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testAfterTimeFilterBranches() {
        Instant limit = Instant.now();
        TimeFilterI tf = new MessageFilter.AfterTimeFilter(limit);

        assertTrue(tf.match(limit));
        assertTrue(tf.match(limit.plusSeconds(1)));
        assertFalse(tf.match(limit.minusSeconds(1)));
    }

    
    /**
     * Execute the <code>testBeforeTimeFilterBranches</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testBeforeTimeFilterBranches() {
        Instant limit = Instant.now();
        TimeFilterI tf = new MessageFilter.BeforeTimeFilter(limit);

        assertTrue(tf.match(limit));
        assertTrue(tf.match(limit.minusSeconds(1)));
        assertFalse(tf.match(limit.plusSeconds(1)));
    }

    
    /**
     * Execute the <code>testAnyTimeFilterAlwaysTrue</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testAnyTimeFilterAlwaysTrue() {
        TimeFilterI tf = new MessageFilter.AnyTimeFilter();

        assertTrue(tf.match(Instant.now()));
        assertTrue(tf.match(Instant.EPOCH));
    }
    
    /**
     * Execute the <code>testMessageFilterGetters</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testMessageFilterGetters() {
        PropertyFilterI[] pfs = new PropertyFilterI[0];
        PropertiesFilterI[] pfs2 = new PropertiesFilterI[0];
        TimeFilterI tf = new MessageFilter.AnyTimeFilter();

        MessageFilter mf = new MessageFilter(pfs, pfs2, tf);

        assertSame(pfs, mf.getPropertyFilters());
        assertSame(pfs2, mf.getPropertiesFilters());
        assertSame(tf, mf.getTimeFilter());
    }

    /**
     * Execute the <code>testGetMultiValuesFilter</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testGetMultiValuesFilter() {
        MessageFilter enclosing = new MessageFilter(null, null, null);

        MessageFilter.MultiValuesFilter mvf =
            enclosing.new MultiValuesFilter("a") {
                @Override
                public boolean match(Serializable... values) {
                    return true;
                }
            };

        MessageFilter.PropertiesFilter pf =
            new MessageFilter.PropertiesFilter(mvf);

        assertSame(mvf, pf.getMultiValuesFilter());
    }
    
    
    /**
     * Execute the <code>testMessageFilterTimeFilterRejects</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testMessageFilterTimeFilterRejects() {
        Instant limit = Instant.now();

        MessageFilter mf = new MessageFilter(
            null,
            null,
            new MessageFilter.AfterTimeFilter(limit)
        );

        Message m = new Message(null, limit.minusSeconds(1));

        assertFalse(mf.match(m));
    }
    
    /**
     * Execute the <code>testMessageFilterPropertiesFilterRejects</code> operation.
     *
     * <p><strong>Contract</strong></p>
     *
     * <pre>
     * pre	{@code true}	// no precondition.
     * post	{@code true}	// no postcondition.
     * </pre>
     *
     */
    @Test
    void testMessageFilterPropertiesFilterRejects() {

        MessageFilter enclosing = new MessageFilter(null, null, null);

        MessageFilter.MultiValuesFilter mvf =
            enclosing.new MultiValuesFilter("x") {
                @Override
                public boolean match(Serializable... values) {
                    return false; 
                }
            };

        PropertiesFilterI pf = new MessageFilter.PropertiesFilter(mvf);

        MessageFilter mf =
            new MessageFilter(null, new PropertiesFilterI[]{pf}, null);

        Message m = new Message(null, Instant.now());
        m.putProperty("x", 10);

        assertFalse(mf.match(m));
    }


    
}
