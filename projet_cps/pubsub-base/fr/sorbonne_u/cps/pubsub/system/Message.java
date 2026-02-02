package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.Hashtable;
import java.util.Map.Entry;

import fr.sorbonne_u.cps.pubsub.exceptions.UnknownPropertyException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class Message implements MessageI{
	public Message(Serializable payload, Instant timeStamp) {
		this.payload = payload;
		this.properties = new Hashtable<>();
		this.timeStamp = timeStamp;
	}
	
	
	public Message(Serializable payload, Hashtable<String, Serializable> properties, Instant timeStamp) {
		this.payload = payload;
		this.properties = properties;
		this.timeStamp = timeStamp;
	}
	

	private static final long serialVersionUID = 1L;
	
	protected Serializable payload;
	protected Instant timeStamp;
	protected Hashtable<String, Serializable> properties;
	
	
	public class Property implements PropertyI {	
		public Property(String name, Serializable value) {
			this.name = name;
			this.value = value;
		}

		private static final long serialVersionUID = 1L;
		private String name;
		private Serializable value;
		

		@Override
		public String getName() {
			return name;
		}

		@Override
		public Serializable getValue() {
			return value;
		}
		
	}

	@Override
	public boolean propertyExists(String name) {
		return properties.containsKey(name);
	}

	@Override
	public void putProperty(String name, Serializable value) {
		properties.put(name, value);
	}

	@Override
	public void removeProperty(String name) throws UnknownPropertyException {
		if(!propertyExists(name)) throw new UnknownPropertyException("Unknown Property " + name);
		properties.remove(name);
	}

	@Override
	public Serializable getPropertyValue(String name) throws UnknownPropertyException {
		if(!propertyExists(name)) throw new UnknownPropertyException("Unknown Property " + name);
		return properties.get(name);
	}

	@Override
	public PropertyI[] getProperties() {
		PropertyI[] p = new Property[properties.size()];
		int i = 0;
		for(Entry<String, Serializable> v : properties.entrySet()) {
			p[i] = new Property(v.getKey(), v.getValue());
			i++;
		}
		return p;
	}
	
	private Hashtable<String, Serializable> toHashTableProperties(PropertyI[] p) {
		Hashtable<String, Serializable> result = new Hashtable<String, Serializable>();
		for(int i = 0; i < p.length; i++) {
			result.put(p[i].getName(), p[i].getValue());
		}
		return result;
	}

	@Override
	public MessageI copy() {
		return new Message(getPayload(), toHashTableProperties(getProperties()), getTimeStamp());
	}

	@Override
	public void setPayload(Serializable payload) {
		this.payload  = payload;
	}

	@Override
	public Serializable getPayload() {
		return payload;
	}

	@Override
	public Instant getTimeStamp() {
		return timeStamp;
	}

}
