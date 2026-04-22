package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.Hashtable;
import java.util.Map.Entry;

import fr.sorbonne_u.cps.pubsub.exceptions.UnknownPropertyException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

public class Message implements MessageI {
	private static final long serialVersionUID = 1L;

	protected Serializable payload;
	protected Instant timeStamp;
	protected Hashtable<String, Serializable> properties;

	public Message(Serializable payload, Instant timeStamp) {
		this(payload, null, timeStamp);
	}

	public Message(Serializable payload, Hashtable<String, Serializable> properties, Instant timeStamp) {
		this.payload = payload;
		this.timeStamp = requireTimeStamp(timeStamp);
		this.properties = copyProperties(properties);
	}

	public class Property implements PropertyI {
		private static final long serialVersionUID = 1L;
		private final String name;
		private final Serializable value;

		public Property(String name, Serializable value) {
			this.name = requirePropertyName(name);
			this.value = value;
		}

		@Override
		public String getName() {
			return this.name;
		}

		@Override
		public Serializable getValue() {
			return this.value;
		}
	}

	protected static Instant requireTimeStamp(Instant timeStamp) {
		if (timeStamp == null) {
			throw new IllegalArgumentException("timeStamp must not be null");
		}
		return timeStamp;
	}

	protected static String requirePropertyName(String name) {
		if (name == null || name.isEmpty()) {
			throw new IllegalArgumentException("property name must not be null or empty");
		}
		return name;
	}

	protected static Hashtable<String, Serializable> copyProperties(Hashtable<String, Serializable> source) {
		Hashtable<String, Serializable> result = new Hashtable<String, Serializable>();
		if (source == null) {
			return result;
		}
		for (Entry<String, Serializable> entry : source.entrySet()) {
			result.put(requirePropertyName(entry.getKey()), entry.getValue());
		}
		return result;
	}

	@Override
	public boolean propertyExists(String name) {
		return this.properties.containsKey(requirePropertyName(name));
	}

	@Override
	public void putProperty(String name, Serializable value) {
		String propertyName = requirePropertyName(name);
		if (this.properties.containsKey(propertyName)) {
			throw new IllegalArgumentException("property already exists: " + propertyName);
		}
		this.properties.put(propertyName, value);
	}

	@Override
	public void removeProperty(String name) throws UnknownPropertyException {
		String propertyName = requirePropertyName(name);
		if (!this.propertyExists(propertyName)) {
			throw new UnknownPropertyException("Unknown Property " + propertyName);
		}
		this.properties.remove(propertyName);
	}

	@Override
	public Serializable getPropertyValue(String name) throws UnknownPropertyException {
		String propertyName = requirePropertyName(name);
		if (!this.propertyExists(propertyName)) {
			throw new UnknownPropertyException("Unknown Property " + propertyName);
		}
		return this.properties.get(propertyName);
	}

	@Override
	public PropertyI[] getProperties() {
		PropertyI[] p = new Property[this.properties.size()];
		int i = 0;
		for (Entry<String, Serializable> entry : this.properties.entrySet()) {
			p[i++] = new Property(entry.getKey(), entry.getValue());
		}
		return p;
	}

	@Override
	public MessageI copy() {
		return new Message(this.payload, this.properties, this.timeStamp);
	}

	@Override
	public void setPayload(Serializable payload) {
		this.payload = payload;
	}

	@Override
	public Serializable getPayload() {
		return this.payload;
	}

	@Override
	public Instant getTimeStamp() {
		return this.timeStamp;
	}
}
