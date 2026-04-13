package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

public class PublicationGossipMessage extends AbstractDistributedGossipMessage {
	private static final long serialVersionUID = 1L;

	public final String publisherReceptionPortURI;
	public final String channel;
	public final MessageI message;

	public PublicationGossipMessage(String emitterURI, String publisherReceptionPortURI, String channel, MessageI message) {
		super(emitterURI);
		this.publisherReceptionPortURI = publisherReceptionPortURI;
		this.channel = channel;
		this.message = message;
	}

	protected PublicationGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI,
			String publisherReceptionPortURI, String channel, MessageI message) {
		super(gossipMessageURI, timestamp, emitterURI);
		this.publisherReceptionPortURI = publisherReceptionPortURI;
		this.channel = channel;
		this.message = message;
	}
	
	@Override
    public void accept(DistributedBroker visitor) {
        visitor.dispatchGossipMessage(this);
    }

	@Override
	public GossipMessageI copyWithNewEmitterURI(String newGossipEmitterURI) {
		return new PublicationGossipMessage(this.gossipMessageURI, this.timestamp, newGossipEmitterURI,
				this.publisherReceptionPortURI, this.channel, this.message);
	}
}
