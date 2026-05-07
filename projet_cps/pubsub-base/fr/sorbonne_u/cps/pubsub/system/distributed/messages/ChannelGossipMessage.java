package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

/**
 * The class <code>ChannelGossipMessage</code> documents the role played by this type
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
public class ChannelGossipMessage extends AbstractDistributedGossipMessage {
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * The enumeration <code>Kind</code> documents the role played by this type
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
	public static enum Kind { CREATE, MODIFY_AUTHORISED_USERS, DESTROY, DESTROY_NOW }

	/**
	 * Attribute storing the kind associated with this instance.
	 */
	public final Kind kind;
	/**
	 * Attribute storing the creator reception uri associated with this instance.
	 */
	public final String creatorReceptionURI;
	/**
	 * Attribute storing the channel associated with this instance.
	 */
	public final String channel;
	/**
	 * Attribute storing the authorised users associated with this instance.
	 */
	public final String authorisedUsers;

	/**
	 * Create an instance of <code>ChannelGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param emitterURI	the emitter uri used by this operation.
	 * @param kind	the kind used by this operation.
	 * @param creatorReceptionURI	the creator reception uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 */
	public ChannelGossipMessage(String emitterURI, Kind kind, String creatorReceptionURI, String channel, String authorisedUsers) {
		super(emitterURI);
		this.kind = kind;
		this.creatorReceptionURI = creatorReceptionURI;
		this.channel = channel;
		this.authorisedUsers = authorisedUsers;
	}

	/**
	 * Create an instance of <code>ChannelGossipMessage</code>.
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
	 * @param kind	the kind used by this operation.
	 * @param creatorReceptionURI	the creator reception uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 */
	protected ChannelGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI,
			Kind kind, String creatorReceptionURI, String channel, String authorisedUsers) {
		super(gossipMessageURI, timestamp, emitterURI);
		this.kind = kind;
		this.creatorReceptionURI = creatorReceptionURI;
		this.channel = channel;
		this.authorisedUsers = authorisedUsers;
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
		return new ChannelGossipMessage(this.gossipMessageURI, this.timestamp, newGossipEmitterURI,
				this.kind, this.creatorReceptionURI, this.channel, this.authorisedUsers);
	}
}
