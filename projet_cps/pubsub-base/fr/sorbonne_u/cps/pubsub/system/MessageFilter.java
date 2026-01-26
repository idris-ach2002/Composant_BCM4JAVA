package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;

import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI.PropertyI;
import fr.sorbonne_u.cps.pubsub.system.Message.Property;

public class MessageFilter implements fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI {
	
	private PropertyFilterI[] propertyFilters;
	private PropertiesFilterI[] propertiesFilters;
	private TimeFilterI timeFilter;
	
	public MessageFilter(PropertyFilterI [] propertyFilters, PropertiesFilterI[] propertiesFilters, TimeFilterI timeFilter) {
		this.propertyFilters = propertyFilters;
		this.propertiesFilters = propertiesFilters;
		this.timeFilter = timeFilter;
	}
	
	public class ValueFilter implements ValueFilterI {

		private static final long serialVersionUID = 1L;

		@Override
		public boolean match(Serializable value) {
			return value.equals(this);
		}
		
	}
	
	public class PropertyFilter implements PropertyFilterI {

		private static final long serialVersionUID = 1L;
		private Property property;

		@Override
		public String getName() {
			return property.getName();
		}

		@Override
		public ValueFilterI getValueFilter() {
			return (ValueFilterI) property.getValue();
		}

		@Override
		public boolean match(PropertyI property) {
			return property.getName().equals(property.getName()) && getValueFilter().match(property.getValue());
		}
		
	}
	
	public class MultiValuesFilter implements MultiValuesFilterI {
		private static final long serialVersionUID = 1L;
		private PropertyFilter[] properties;
		

		public MultiValuesFilter(PropertyFilter[] properties) {
			this.properties = properties;
		}

		@Override
		public String[] getNames() {
			String [] names = new String[properties.length];
			int i = 0;
			for (PropertyFilter p : properties) {
				names[i] = p.getName();
				i++;
			}
			return names;
		}

		@Override
		public boolean match(Serializable... values) {
			for (PropertyFilter p : properties) {
				for (Serializable s : values) {
					if (p.getValueFilter().match(s)) {
						return false;
					}
				}
			}
			return true;
		}
		
	}
	
	public class PropertiesFilter implements PropertiesFilterI {
		
		public PropertiesFilter(MultiValuesFilterI multiValuesFilter) {
			this.multiValuesFilter = multiValuesFilter;
		}

		private static final long serialVersionUID = 1L;
		private MultiValuesFilterI multiValuesFilter;

		@Override
		public MultiValuesFilterI getMultiValuesFilter() {
			return multiValuesFilter;
		}

		@Override
		public boolean match(PropertyI... properties) {
			Serializable [] s = new Serializable[properties.length];
			for (int i = 0; i < properties.length; i++) {
				s[i] = properties[i].getValue();
			}
			return multiValuesFilter.match(s);
		}
	} 
	
	public class TimeFilter implements TimeFilterI {
		
		private static final long serialVersionUID = 1L;
		private Instant time;
		
		public TimeFilter(Instant time) {
			this.time = time;
		}
		
		@Override
		public boolean match(Instant timestamp) {
			return time.equals(timestamp);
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
		PropertyI [] properties = message.getProperties();
		for (PropertyI p : properties) {
			
		}
	}

}
