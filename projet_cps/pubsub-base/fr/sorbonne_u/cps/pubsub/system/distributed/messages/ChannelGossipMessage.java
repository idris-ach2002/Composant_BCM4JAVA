package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

public class ChannelGossipMessage extends AbstractDistributedGossipMessage {
	private static final long serialVersionUID = 1L;

	public static enum Kind { CREATE, MODIFY_AUTHORISED_USERS, DESTROY, DESTROY_NOW }

	public final Kind kind;
	public final String creatorReceptionURI;
	public final String channel;
	public final String authorisedUsers;

	public ChannelGossipMessage(String emitterURI, Kind kind, String creatorReceptionURI, String channel, String authorisedUsers) {
		super(emitterURI);
		this.kind = kind;
		this.creatorReceptionURI = creatorReceptionURI;
		this.channel = channel;
		this.authorisedUsers = authorisedUsers;
	}

	protected ChannelGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI,
			Kind kind, String creatorReceptionURI, String channel, String authorisedUsers) {
		super(gossipMessageURI, timestamp, emitterURI);
		this.kind = kind;
		this.creatorReceptionURI = creatorReceptionURI;
		this.channel = channel;
		this.authorisedUsers = authorisedUsers;
	}
	
	@Override
    public void accept(DistributedBroker visitor) {
        visitor.dispatchGossipMessage(this);
    }

	@Override
	public GossipMessageI copyWithNewEmitterURI(String newGossipEmitterURI) {
		return new ChannelGossipMessage(this.gossipMessageURI, this.timestamp, newGossipEmitterURI,
				this.kind, this.creatorReceptionURI, this.channel, this.authorisedUsers);
	}
}
