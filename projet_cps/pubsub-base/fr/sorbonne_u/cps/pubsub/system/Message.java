package fr.sorbonne_u.cps.pubsub.system;

import java.io.Serializable;
import java.time.Instant;
import java.util.Hashtable;
import java.util.Map.Entry;

import fr.sorbonne_u.cps.pubsub.exceptions.UnknownPropertyException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;

/**
 * The class <code>Message</code> documents the role played by this type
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
public class Message implements MessageI{
	/**
	 * Create an instance of <code>Message</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param payload	the payload used by this operation.
	 * @param timeStamp	the time stamp used by this operation.
	 */
	public Message(Serializable payload, Instant timeStamp) {
		this.payload = payload;
		this.properties = new Hashtable<>();
		this.timeStamp = timeStamp;
	}
	
	
	/**
	 * Create an instance of <code>Message</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param payload	the payload used by this operation.
	 * @param properties	the properties used by this operation.
	 * @param timeStamp	the time stamp used by this operation.
	 */
	public Message(Serializable payload, Hashtable<String, Serializable> properties, Instant timeStamp) {
		this.payload = payload;
		this.properties = properties;
		this.timeStamp = timeStamp;
	}
	

	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;
	
	/**
	 * Attribute storing the payload associated with this instance.
	 */
	protected Serializable payload;
	/**
	 * Attribute storing the time stamp associated with this instance.
	 */
	protected Instant timeStamp;
	/**
	 * Attribute storing the string associated with this instance.
	 */
	protected Hashtable<String, Serializable> properties;
	
	
	/**
	 * The class <code>Property</code> documents the role played by this type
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
	public class Property implements PropertyI {	
		/**
		 * Create an instance of <code>Property</code>.
		 *
		 * <p><strong>Contract</strong></p>
		 *
		 * <pre>
		 * pre	{@code true}	// no precondition.
		 * post	{@code true}	// no postcondition.
		 * </pre>
		 *
		 * @param name	the name used by this operation.
		 * @param value	the value used by this operation.
		 */
		public Property(String name, Serializable value) {
			this.name = name;
			this.value = value;
		}

		/**
		 * Attribute storing the serial version uid associated with this instance.
		 */
		private static final long serialVersionUID = 1L;
		/**
		 * Attribute storing the name associated with this instance.
		 */
		private String name;
		/**
		 * Attribute storing the value associated with this instance.
		 */
		private Serializable value;
		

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
		 * Implementation of the inherited <code>getValue</code> operation.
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
		public Serializable getValue() {
			return value;
		}
		
	}

	/**
	 * Implementation of the inherited <code>propertyExists</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param name	the name used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean propertyExists(String name) {
		return properties.containsKey(name);
	}

	/**
	 * Implementation of the inherited <code>putProperty</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param name	the name used by this operation.
	 * @param value	the value used by this operation.
	 */
	@Override
	public void putProperty(String name, Serializable value) {
		properties.put(name, value);
	}

	/**
	 * Implementation of the inherited <code>removeProperty</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param name	the name used by this operation.
	 * @throws UnknownPropertyException	if the operation cannot be completed.
	 */
	@Override
	public void removeProperty(String name) throws UnknownPropertyException {
		if(!propertyExists(name)) throw new UnknownPropertyException("Unknown Property " + name);
		properties.remove(name);
	}

	/**
	 * Implementation of the inherited <code>getPropertyValue</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param name	the name used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownPropertyException	if the operation cannot be completed.
	 */
	@Override
	public Serializable getPropertyValue(String name) throws UnknownPropertyException {
		if(!propertyExists(name)) throw new UnknownPropertyException("Unknown Property " + name);
		return properties.get(name);
	}

	/**
	 * Implementation of the inherited <code>getProperties</code> operation.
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
	public PropertyI[] getProperties() {
		PropertyI[] p = new Property[properties.size()];
		int i = 0;
		for(Entry<String, Serializable> v : properties.entrySet()) {
			p[i] = new Property(v.getKey(), v.getValue());
			i++;
		}
		return p;
	}
	
	/**
	 * Return the to hash table properties value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param p	the p used by this operation.
	 * @return	the result produced by this operation.
	 */
	private Hashtable<String, Serializable> toHashTableProperties(PropertyI[] p) {
		Hashtable<String, Serializable> result = new Hashtable<String, Serializable>();
		for(int i = 0; i < p.length; i++) {
			result.put(p[i].getName(), p[i].getValue());
		}
		return result;
	}

	/**
	 * Implementation of the inherited <code>copy</code> operation.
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
	public MessageI copy() {
		return new Message(getPayload(), toHashTableProperties(getProperties()), getTimeStamp());
	}

	/**
	 * Implementation of the inherited <code>setPayload</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param payload	the payload used by this operation.
	 */
	@Override
	public void setPayload(Serializable payload) {
		this.payload  = payload;
	}

	/**
	 * Implementation of the inherited <code>getPayload</code> operation.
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
	public Serializable getPayload() {
		return payload;
	}

	/**
	 * Implementation of the inherited <code>getTimeStamp</code> operation.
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
	public Instant getTimeStamp() {
		return timeStamp;
	}

}
