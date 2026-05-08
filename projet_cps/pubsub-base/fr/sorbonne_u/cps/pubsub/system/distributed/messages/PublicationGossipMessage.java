package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

/**
 * The class <code>PublicationGossipMessage</code> documents the role played by this type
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
public class PublicationGossipMessage extends AbstractDistributedGossipMessage {
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the publisher reception port uri associated with this instance.
	 */
	public final String publisherReceptionPortURI;
	/**
	 * Attribute storing the channel associated with this instance.
	 */
	public final String channel;
	/**
	 * Attribute storing the message associated with this instance.
	 */
	public final MessageI message;

	/**
	 * Create an instance of <code>PublicationGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param emitterURI	the emitter uri used by this operation.
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 */
	public PublicationGossipMessage(String emitterURI, String publisherReceptionPortURI, String channel, MessageI message) {
		super(emitterURI);
		this.publisherReceptionPortURI = publisherReceptionPortURI;
		this.channel = channel;
		this.message = message;
	}

	/**
	 * Create an instance of <code>PublicationGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param gossipMessageURI	the gossip message uri used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 * @param emitterURI	the emitter uri used by this operation.
	 * @param publisherReceptionPortURI	the publisher reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 */
	protected PublicationGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI,
			String publisherReceptionPortURI, String channel, MessageI message) {
		super(gossipMessageURI, timestamp, emitterURI);
		this.publisherReceptionPortURI = publisherReceptionPortURI;
		this.channel = channel;
		this.message = message;
	}
	
	/**
	 * Implementation of the inherited <code>accept</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param visitor	the visitor used by this operation.
	 */
	@Override
    public void accept(DistributedBroker visitor) {
        visitor.dispatchGossipMessage(this);
    }

	/**
	 * Implementation of the inherited <code>copyWithNewEmitterURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param newGossipEmitterURI	the new gossip emitter uri used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public GossipMessageI copyWithNewEmitterURI(String newGossipEmitterURI) {
		return new PublicationGossipMessage(this.gossipMessageURI, this.timestamp, newGossipEmitterURI,
				this.publisherReceptionPortURI, this.channel, this.message);
	}
}
