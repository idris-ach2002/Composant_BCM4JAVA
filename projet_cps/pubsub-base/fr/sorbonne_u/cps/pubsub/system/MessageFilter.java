package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class MessageFilter implements MessageFilterI {

	private static final long serialVersionUID = 1L;

	protected PropertyFilterI[] propertyFilters;
	protected PropertiesFilterI[] propertiesFilters;
	protected TimeFilterI timeFilter;

	public MessageFilter(PropertyFilterI [] propertyFilters, PropertiesFilterI[] propertiesFilters, TimeFilterI timeFilter) {
		this.propertyFilters = propertyFilters;
		this.propertiesFilters = propertiesFilters;
		this.timeFilter = timeFilter;
	}

	public static class EqualsValueFilter implements ValueFilterI {
		private static final long serialVersionUID = 1L;
		protected final Serializable expected;

		public EqualsValueFilter(Serializable expected) {
			this.expected = expected;
		}

		@Override
		public boolean match(Serializable value) {
			return expected == null ? value == null : expected.equals(value);
		}
	}

	public static class ComparableValueFilter<T extends Serializable & Comparable<T>> implements ValueFilterI {

		private static final long serialVersionUID = 1L;

		public enum Operator {
			LESS_THAN, LESS_OR_EQUAL, GREATER_THAN, GREATER_OR_EQUAL
		}

		protected final T reference;
		protected final Operator op;

		public ComparableValueFilter(T reference, Operator op) {
			this.reference = reference;
			this.op = op;
		}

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
			default:
				return false;
			}
		}
	}

	public static class PropertyFilter implements PropertyFilterI {
		private static final long serialVersionUID = 1L;

		protected final String name;
		protected final ValueFilterI valueFilter;

		public PropertyFilter(String name, ValueFilterI valueFilter) {
			this.name = name;
			this.valueFilter = valueFilter;
		}

		@Override
		public String getName() {
			return name;
		}

		@Override
		public ValueFilterI getValueFilter() {
			return valueFilter;
		}

		@Override
		public boolean match(MessageI.PropertyI property) {
			return property.getName().equals(name) && valueFilter.match(property.getValue());
		}
	}

	public static class AnyValueFilter implements ValueFilterI {
		private static final long serialVersionUID = 1L;

		@Override
		public boolean match(Serializable value) {
			return true;
		}
	}

	public abstract class MultiValuesFilter implements MultiValuesFilterI {
		private static final long serialVersionUID = 1L;
		protected final String[] names;

		public MultiValuesFilter(String... names) {
			this.names = names;
		}

		@Override
		public String[] getNames() {
			return names;
		}

		@Override
		public abstract boolean match(Serializable... values);
	}

	public static class PropertiesFilter implements PropertiesFilterI {
		private static final long serialVersionUID = 1L;
		protected final MultiValuesFilterI multiValuesFilter;

		public PropertiesFilter(MultiValuesFilterI multiValuesFilter) {
			this.multiValuesFilter = multiValuesFilter;
		}

		@Override
		public MultiValuesFilterI getMultiValuesFilter() {
			return multiValuesFilter;
		}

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

	public static class AfterTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;
		protected final Instant limit;

		public AfterTimeFilter(Instant limit) {
			this.limit = limit;
		}

		@Override
		public boolean match(Instant timestamp) {
			return !timestamp.isBefore(limit);
		}
	}

	public static class BeforeTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;
		protected final Instant limit;

		public BeforeTimeFilter(Instant limit) {
			this.limit = limit;
		}

		@Override
		public boolean match(Instant timestamp) {
			return !timestamp.isAfter(limit);
		}
	}

	public static class IntervalTimeFilter implements TimeFilterI {
		private static final long serialVersionUID = 1L;
		protected final Instant start;
		protected final Instant end;

		public IntervalTimeFilter(Instant start, Instant end) {
			this.start = start;
			this.end = end;
		}

		@Override
		public boolean match(Instant timestamp) {
			return !timestamp.isBefore(start) && !timestamp.isAfter(end);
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
		return propertyFilters;
	}

	@Override
	public PropertiesFilterI[] getPropertiesFilters() {
		return propertiesFilters;
	}

	@Override
	public TimeFilterI getTimeFilter() {
		return timeFilter;
	}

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
