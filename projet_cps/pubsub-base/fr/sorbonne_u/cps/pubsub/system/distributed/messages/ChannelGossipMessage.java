package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

/**
 * The class <code>ChannelGossipMessage</code> implements one component of the CPS publish/subscribe application.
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
public class ChannelGossipMessage extends AbstractDistributedGossipMessage {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * The enumeration <code>Kind</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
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
	public static enum Kind { CREATE, MODIFY_AUTHORISED_USERS, DESTROY, DESTROY_NOW }

	/**
	 * Channel operation propagated to neighbouring brokers.
	 */
	public final Kind kind;
	/**
	 * Reception URI of the client that created the propagated channel.
	 */
	public final String creatorReceptionURI;
	/**
	 * Channel whose lifecycle change is propagated.
	 */
	public final String channel;
	/**
	 * Authorization regular expression propagated with the channel state.
	 */
	public final String authorisedUsers;

	/**
	 * Create an instance of <code>ChannelGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code emitterURI != null && !emitterURI.isEmpty()}
	 * pre	{@code creatorReceptionURI != null && !creatorReceptionURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code authorisedUsers != null && !authorisedUsers.isEmpty()}
	 * post	{@code this.kind == kind}
	 * post	{@code this.creatorReceptionURI == creatorReceptionURI}
	 * post	{@code this.channel == channel}
	 * post	{@code this.authorisedUsers == authorisedUsers}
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
	 * pre	{@code gossipMessageURI != null && !gossipMessageURI.isEmpty()}
	 * pre	{@code timestamp != null}
	 * pre	{@code emitterURI != null && !emitterURI.isEmpty()}
	 * pre	{@code creatorReceptionURI != null && !creatorReceptionURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code authorisedUsers != null && !authorisedUsers.isEmpty()}
	 * post	{@code this.kind == kind}
	 * post	{@code this.creatorReceptionURI == creatorReceptionURI}
	 * post	{@code this.channel == channel}
	 * post	{@code this.authorisedUsers == authorisedUsers}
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
	 * post	the message has been dispatched to the visitor broker.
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
	 * pre	{@code newGossipEmitterURI != null && !newGossipEmitterURI.isEmpty()}
	 * post	{@code return != null}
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
