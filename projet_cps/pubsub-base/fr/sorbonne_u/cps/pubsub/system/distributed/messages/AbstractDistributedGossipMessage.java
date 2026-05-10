package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;
import java.util.UUID;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

/**
 * The class <code>AbstractDistributedGossipMessage</code> implements one component of the CPS publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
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
public abstract class AbstractDistributedGossipMessage implements GossipMessageI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Unique identifier used to detect already propagated gossip messages.
	 */
	protected final String gossipMessageURI;
	/**
	 * Emission instant used for gossip ordering and retention.
	 */
	protected final Instant timestamp;
	/**
	 * Broker URI of the node that originally emitted the gossip message.
	 */
	protected final String emitterURI;

	/**
	 * Create an instance of <code>AbstractDistributedGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code emitterURI != null && !emitterURI.isEmpty()}
	 * post	{@code getClass() == AbstractDistributedGossipMessage.class}
	 * </pre>
	 *
	 * @param emitterURI	the emitter uri used by this operation.
	 */
	protected AbstractDistributedGossipMessage(String emitterURI) {
		this(UUID.randomUUID().toString(), Instant.now(), emitterURI);
	}

	/**
	 * Create an instance of <code>AbstractDistributedGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code gossipMessageURI != null && !gossipMessageURI.isEmpty()}
	 * pre	{@code timestamp != null}
	 * pre	{@code emitterURI != null && !emitterURI.isEmpty()}
	 * post	{@code this.gossipMessageURI == gossipMessageURI}
	 * post	{@code this.timestamp == timestamp}
	 * post	{@code this.emitterURI == emitterURI}
	 * </pre>
	 *
	 * @param gossipMessageURI	the gossip message uri used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 * @param emitterURI	the emitter uri used by this operation.
	 */
	protected AbstractDistributedGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI) {
		this.gossipMessageURI = gossipMessageURI;
		this.timestamp = timestamp;
		this.emitterURI = emitterURI;
	}

	/**
	 * Implementation of the inherited <code>gossipMessageURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.gossipMessageURI}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public String gossipMessageURI() {
		return this.gossipMessageURI;
	}

	/**
	 * Implementation of the inherited <code>timestamp</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.timestamp}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	@Override
	public Instant timestamp() {
		return this.timestamp;
	}

	/**
	 * Return the emitter uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return == this.emitterURI}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public String emitterURI() {
		return this.emitterURI;
	}

	/**
	 * Execute the <code>accept</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the message has been dispatched to the visitor broker.
	 * </pre>
	 *
	 * @param visitor	the visitor used by this operation.
	 */
	public abstract void accept(DistributedBroker visitor);
}
