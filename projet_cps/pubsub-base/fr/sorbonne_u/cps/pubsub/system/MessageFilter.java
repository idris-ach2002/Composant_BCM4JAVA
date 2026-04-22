package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class MessageFilter implements MessageFilterI {
	private static final long serialVersionUID = 1L;

	protected final PropertyFilterI[] propertyFilters;
	protected final PropertiesFilterI[] propertiesFilters;
	protected final TimeFilterI timeFilter;

	public MessageFilter(PropertyFilterI[] propertyFilters, PropertiesFilterI[] propertiesFilters, TimeFilterI timeFilter) {
		this.propertyFilters = propertyFilters != null ? Arrays.copyOf(propertyFilters, propertyFilters.length) : new PropertyFilterI[0];
		this.propertiesFilters = propertiesFilters != null ? Arrays.copyOf(propertiesFilters, propertiesFilters.length) : new PropertiesFilterI[0];
		this.timeFilter = timeFilter != null ? timeFilter : new AnyTimeFilter();
	}

	public static class EqualsValueFilter implements ValueFilterI {
		private static final long serialVersionUID = 1L;
		protected final Serializable expected;

		public EqualsValueFilter(Serializable expected) {
			this.expected = expected;
		}

		@Override
		public boolean match(Serializable value) {
			return this.expected == null ? value == null : this.expected.equals(value);
		}
	}

	public abstract static class ComparableValueFilter<T extends Serializable & Comparable<T>> implements ValueFilterI {
		private static final long serialVersionUID = 1L;
		protected final T reference;

		protected ComparableValueFilter(T reference) {
			if (reference == null) {
				throw new IllegalArgumentException("reference must not be null");
			}
			this.reference = reference;
		}

		@SuppressWarnings("unchecked")
		protected final T castValue(Serializable value) {
			if (value == null) {
				return null;
			}
			return (T) value;
		}
	}

	public static final class LessThanValueFilter<T extends Serializable & Comparable<T>> extends ComparableValueFilter<T> {
		private static final long serialVersionUID = 1L;

		public LessThanValueFilter(T reference) {
			super(reference);
		}

		@Override
		public boolean match(Serializable value) {
			T current = this.castValue(value);
			return current != null && current.compareTo(this.reference) < 0;
		}
	}

	public static final class LessOrEqualValueFilter<T extends Serializable & Comparable<T>> extends ComparableValueFilter<T> {
		private static final long serialVersionUID = 1L;

		public LessOrEqualValueFilter(T reference) {
			super(reference);
		}

		@Override
		public boolean match(Serializable value) {
			T current = this.castValue(value);
			return current != null && current.compareTo(this.reference) <= 0;
		}
	}

	public static final class GreaterThanValueFilter<T extends Serializable & Comparable<T>> extends ComparableValueFilter<T> {
		private static final long serialVersionUID = 1L;

		public GreaterThanValueFilter(T reference) {
			super(reference);
		}

		@Override
		public boolean match(Serializable value) {
			T current = this.castValue(value);
			return current != null && current.compareTo(this.reference) > 0;
		}
	}

	public static final class GreaterOrEqualValueFilter<T extends Serializable & Comparable<T>> extends ComparableValueFilter<T> {
		private static final long serialVersionUID = 1L;

		public GreaterOrEqualValueFilter(T reference) {
			super(reference);
		}

		@Override
		public boolean match(Serializable value) {
			T current = this.castValue(value);
			return current != null && current.compareTo(this.reference) >= 0;
		}
	}

	public static class PropertyFilter implements PropertyFilterI {
		private static final long serialVersionUID = 1L;
		protected final String name;
		protected final ValueFilterI valueFilter;

		public PropertyFilter(String name, ValueFilterI valueFilter) {
			if (name == null || name.isEmpty()) {
				throw new IllegalArgumentException("property filter name must not be null or empty");
			}
			if (valueFilter == null) {
				throw new IllegalArgumentException("valueFilter must not be null");
			}
			this.name = name;
			this.valueFilter = valueFilter;
		}

		@Override
		public String getName() {
			return this.name;
		}

		@Override
		public ValueFilterI getValueFilter() {
			return this.valueFilter;
		}

		@Override
		public boolean match(MessageI.PropertyI property) {
			return property != null && this.name.equals(property.getName()) && this.valueFilter.match(property.getValue());
		}
	}

	public static class AnyValueFilter implements ValueFilterI {
		private static final long serialVersionUID = 1L;

		@Override
		public boolean match(Serializable value) {
			return true;
		}
	}

	public abstract static class MultiValuesFilter implements MultiValuesFilterI {
		private static final long serialVersionUID = 1L;
		protected final String[] names;

		public MultiValuesFilter(String... names) {
			if (names == null || names.length == 0) {
				throw new IllegalArgumentException("names must not be null or empty");
			}
			this.names = Arrays.copyOf(names, names.length);
		}

		@Override
		public String[] getNames() {
			return Arrays.copyOf(this.names, this.names.length);
		}

		@Override
		public abstract boolean match(Serializable... values);
	}

	public static class PropertiesFilter implements PropertiesFilterI {
		private static final long serialVersionUID = 1L;
		protected final MultiValuesFilterI multiValuesFilter;

		public PropertiesFilter(MultiValuesFilterI multiValuesFilter) {
			if (multiValuesFilter == null) {
				throw new IllegalArgumentException("multiValuesFilter must not be null");
			}
			this.multiValuesFilter = multiValuesFilter;
		}

		@Override
		public MultiValuesFilterI getMultiValuesFilter() {
			return this.multiValuesFilter;
		}

		@Override
		public boolean match(MessageI.PropertyI... properties) {
			if (properties == null || properties.length == 0) {
				return false;
			}
			Map<String, Serializable> valuesByName = new HashMap<String, Serializable>();
			for (MessageI.PropertyI property : properties) {
				if (property != null) {
					valuesByName.put(property.getName(), property.getValue());
				}
			}

			String[] names = this.multiValuesFilter.getNames();
			Serializable[] values = new Serializable[names.length];
			for (int i = 0; i < names.length; i++) {
				if (!valuesByName.containsKey(names[i])) {
					return false;
				}
				values[i] = valuesByName.get(names[i]);
			}
			return this.multiValuesFilter.match(values);
		}
	}

	public static class AfterTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;
		protected final Instant limit;

		public AfterTimeFilter(Instant limit) {
			if (limit == null) {
				throw new IllegalArgumentException("limit must not be null");
			}
			this.limit = limit;
		}

		@Override
		public boolean match(Instant timestamp) {
			return timestamp != null && !timestamp.isBefore(this.limit);
		}
	}

	public static class BeforeTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;
		protected final Instant limit;

		public BeforeTimeFilter(Instant limit) {
			if (limit == null) {
				throw new IllegalArgumentException("limit must not be null");
			}
			this.limit = limit;
		}

		@Override
		public boolean match(Instant timestamp) {
			return timestamp != null && !timestamp.isAfter(this.limit);
		}
	}

	public static class IntervalTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;
		protected final Instant start;
		protected final Instant end;

		public IntervalTimeFilter(Instant start, Instant end) {
			if (start == null || end == null) {
				throw new IllegalArgumentException("start and end must not be null");
			}
			if (end.isBefore(start)) {
				throw new IllegalArgumentException("end must not be before start");
			}
			this.start = start;
			this.end = end;
		}

		@Override
		public boolean match(Instant timestamp) {
			return timestamp != null && !timestamp.isBefore(this.start) && !timestamp.isAfter(this.end);
		}
	}

	public static class AnyTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;

		@Override
		public boolean match(Instant timestamp) {
			return true;
		}
	}

	@Override
	public PropertyFilterI[] getPropertyFilters() {
		return Arrays.copyOf(this.propertyFilters, this.propertyFilters.length);
	}

	@Override
	public PropertiesFilterI[] getPropertiesFilters() {
		return Arrays.copyOf(this.propertiesFilters, this.propertiesFilters.length);
	}

	@Override
	public TimeFilterI getTimeFilter() {
		return this.timeFilter;
	}

	@Override
	public boolean match(MessageI message) {
		if (message == null) {
			return false;
		}
		if (!this.timeFilter.match(message.getTimeStamp())) {
			return false;
		}

		MessageI.PropertyI[] props = message.getProperties();
		Map<String, MessageI.PropertyI> propertyByName = new HashMap<String, MessageI.PropertyI>();
		for (MessageI.PropertyI property : props) {
			if (property != null) {
				propertyByName.put(property.getName(), property);
			}
		}

		for (PropertyFilterI pf : this.propertyFilters) {
			MessageI.PropertyI property = propertyByName.get(pf.getName());
			if (property == null || !pf.match(property)) {
				return false;
			}
		}

		for (PropertiesFilterI pf : this.propertiesFilters) {
			if (!pf.match(props)) {
				return false;
			}
		}

		return true;
	}
}
