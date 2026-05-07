package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

/**
 * The class <code>MessageFilter</code> documents the role played by this type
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
public class MessageFilter implements MessageFilterI {

	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the property filters associated with this instance.
	 */
	protected PropertyFilterI[] propertyFilters;
	/**
	 * Attribute storing the properties filters associated with this instance.
	 */
	protected PropertiesFilterI[] propertiesFilters;
	/**
	 * Attribute storing the time filter associated with this instance.
	 */
	protected TimeFilterI timeFilter;

	/**
	 * Create an instance of <code>MessageFilter</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param propertyFilters	the property filters used by this operation.
	 * @param propertiesFilters	the properties filters used by this operation.
	 * @param timeFilter	the time filter used by this operation.
	 */
	public MessageFilter(PropertyFilterI [] propertyFilters, PropertiesFilterI[] propertiesFilters, TimeFilterI timeFilter) {
		this.propertyFilters = propertyFilters;
		this.propertiesFilters = propertiesFilters;
		this.timeFilter = timeFilter;
	}

	/**
	 * The class <code>EqualsValueFilter</code> documents the role played by this type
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
	public static class EqualsValueFilter implements ValueFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the expected associated with this instance.
		 */
		protected final Serializable expected;

		/**
		 * Create an instance of <code>EqualsValueFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param expected	the expected used by this operation.
		 */
		public EqualsValueFilter(Serializable expected) {
			this.expected = expected;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param value	the value used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Serializable value) {
			return expected == null ? value == null : expected.equals(value);
		}
	}

	/**
	 * The class <code>ComparableValueFilter</code> documents the role played by this type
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
	public static class ComparableValueFilter<T extends Serializable & Comparable<T>> implements ValueFilterI {

		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;

		/**
		 * The enumeration <code>Operator</code> documents the role played by this type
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
		public enum Operator {
			LESS_THAN, LESS_OR_EQUAL, GREATER_THAN, GREATER_OR_EQUAL
		}

		/**
		 * Attribute storing the reference associated with this instance.
		 */
		protected final T reference;
		/**
		 * Attribute storing the op associated with this instance.
		 */
		protected final Operator op;

		/**
		 * Create an instance of <code>ComparableValueFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param reference	the reference used by this operation.
		 * @param op	the op used by this operation.
		 */
		public ComparableValueFilter(T reference, Operator op) {
			this.reference = reference;
			this.op = op;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param value	the value used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Serializable value) {
			if (value == null)
				return false;
			@SuppressWarnings("unchecked")
			T v = (T) value;
			int cmp = v.compareTo(reference);

			switch (op) {
			case LESS_THAN:
				return cmp < 0;
			case LESS_OR_EQUAL:
				return cmp <= 0;
			case GREATER_THAN:
				return cmp > 0;
			case GREATER_OR_EQUAL:
				return cmp >= 0;
			}
			return false;
		}
	}

	/**
	 * The class <code>PropertyFilter</code> documents the role played by this type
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
	public static class PropertyFilter implements PropertyFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;

		/**
		 * Attribute storing the name associated with this instance.
		 */
		protected final String name;
		/**
		 * Attribute storing the value filter associated with this instance.
		 */
		protected final ValueFilterI valueFilter;

		/**
		 * Create an instance of <code>PropertyFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param name	the name used by this operation.
		 * @param valueFilter	the value filter used by this operation.
		 */
		public PropertyFilter(String name, ValueFilterI valueFilter) {
			this.name = name;
			this.valueFilter = valueFilter;
		}

		/**
		 * Implementation of the inherited <code>getName</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		@Override
		public String getName() {
			return name;
		}

		/**
		 * Implementation of the inherited <code>getValueFilter</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		@Override
		public ValueFilterI getValueFilter() {
			return valueFilter;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param property	the property used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(MessageI.PropertyI property) {
			return property.getName().equals(name) && valueFilter.match(property.getValue());
		}
	}

	/**
	 * The class <code>AnyValueFilter</code> documents the role played by this type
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
	public static class AnyValueFilter implements ValueFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param value	the value used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Serializable value) {
			return true;
		}
	}

	/**
	 * The class <code>MultiValuesFilter</code> documents the role played by this type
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
	public abstract class MultiValuesFilter implements MultiValuesFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the names associated with this instance.
		 */
		protected final String[] names;

		/**
		 * Create an instance of <code>MultiValuesFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param names	the names used by this operation.
		 */
		public MultiValuesFilter(String... names) {
			this.names = names;
		}

		/**
		 * Implementation of the inherited <code>getNames</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		@Override
		public String[] getNames() {
			return names;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param values	the values used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public abstract boolean match(Serializable... values);
	}

	/**
	 * The class <code>PropertiesFilter</code> documents the role played by this type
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
	public static class PropertiesFilter implements PropertiesFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the multi values filter associated with this instance.
		 */
		protected final MultiValuesFilterI multiValuesFilter;

		/**
		 * Create an instance of <code>PropertiesFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param multiValuesFilter	the multi values filter used by this operation.
		 */
		public PropertiesFilter(MultiValuesFilterI multiValuesFilter) {
			this.multiValuesFilter = multiValuesFilter;
		}

		/**
		 * Implementation of the inherited <code>getMultiValuesFilter</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @return	the result produced by this operation.
		 */
		@Override
		public MultiValuesFilterI getMultiValuesFilter() {
			return multiValuesFilter;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param properties	the properties used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(MessageI.PropertyI... properties) {
			HashMap<String, Serializable> map = new HashMap<>();
			for (MessageI.PropertyI p : properties) {
				map.put(p.getName(), p.getValue());
			}

			String[] names = multiValuesFilter.getNames();
			Serializable[] values = new Serializable[names.length];

			for (int i = 0; i < names.length; i++) {
				if (!map.containsKey(names[i]))
					return false;
				values[i] = map.get(names[i]);
			}
			return multiValuesFilter.match(values);
		}
	}

	/**
	 * The class <code>AfterTimeFilter</code> documents the role played by this type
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
	public static class AfterTimeFilter implements TimeFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the limit associated with this instance.
		 */
		protected final Instant limit;

		/**
		 * Create an instance of <code>AfterTimeFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param limit	the limit used by this operation.
		 */
		public AfterTimeFilter(Instant limit) {
			this.limit = limit;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param timestamp	the timestamp used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Instant timestamp) {
			return !timestamp.isBefore(limit);
		}
	}

	/**
	 * The class <code>BeforeTimeFilter</code> documents the role played by this type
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
	public static class BeforeTimeFilter implements TimeFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the limit associated with this instance.
		 */
		protected final Instant limit;

		/**
		 * Create an instance of <code>BeforeTimeFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param limit	the limit used by this operation.
		 */
		public BeforeTimeFilter(Instant limit) {
			this.limit = limit;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param timestamp	the timestamp used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Instant timestamp) {
			return !timestamp.isAfter(limit);
		}
	}

	/**
	 * The class <code>IntervalTimeFilter</code> documents the role played by this type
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
	public static class IntervalTimeFilter implements TimeFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the start associated with this instance.
		 */
		protected final Instant start;
		/**
		 * Attribute storing the end associated with this instance.
		 */
		protected final Instant end;

		/**
		 * Create an instance of <code>IntervalTimeFilter</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param start	the start used by this operation.
		 * @param end	the end used by this operation.
		 */
		public IntervalTimeFilter(Instant start, Instant end) {
			this.start = start;
			this.end = end;
		}

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param timestamp	the timestamp used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Instant timestamp) {
			return !timestamp.isBefore(start) && !timestamp.isAfter(end);
		}
	}

	/**
	 * The class <code>AnyTimeFilter</code> documents the role played by this type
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
	public static class AnyTimeFilter implements TimeFilterI {
		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;

		/**
		 * Implementation of the inherited <code>match</code> operation.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param timestamp	the timestamp used by this operation.
		 * @return	the result produced by this operation.
		 */
		@Override
		public boolean match(Instant timestamp) {
			return true;
		}
	}

	/**
	 * Implementation of the inherited <code>getPropertyFilters</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public PropertyFilterI[] getPropertyFilters() {
		return propertyFilters;
	}

	/**
	 * Implementation of the inherited <code>getPropertiesFilters</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public PropertiesFilterI[] getPropertiesFilters() {
		return propertiesFilters;
	}

	/**
	 * Implementation of the inherited <code>getTimeFilter</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public TimeFilterI getTimeFilter() {
		return timeFilter;
	}

	/**
	 * Implementation of the inherited <code>match</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param message	the message used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean match(MessageI message) {

		if (timeFilter != null && !timeFilter.match(message.getTimeStamp()))
			return false;

		MessageI.PropertyI[] props = message.getProperties();

		if (propertyFilters != null) {
			for (PropertyFilterI pf : propertyFilters) {
				boolean found = false;
				for (MessageI.PropertyI p : props) {
					if (pf.match(p)) {
						found = true;
						break;
					}
				}
				if (!found)
					return false;
			}
		}

		if (propertiesFilters != null) {
			for (PropertiesFilterI pf : propertiesFilters) {
				if (!pf.match(props))
					return false;
			}
		}

		return true;
	}
}
