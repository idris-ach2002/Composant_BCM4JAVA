package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;
import java.util.UUID;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

public abstract class AbstractDistributedGossipMessage implements GossipMessageI {
	private static final long serialVersionUID = 1L;

	protected final String gossipMessageURI;
	protected final Instant timestamp;
	protected final String emitterURI;

	protected AbstractDistributedGossipMessage(String emitterURI) {
		this(UUID.randomUUID().toString(), Instant.now(), emitterURI);
	}

	protected AbstractDistributedGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI) {
		this.gossipMessageURI = gossipMessageURI;
		this.timestamp = timestamp;
		this.emitterURI = emitterURI;
	}

	@Override
	public String gossipMessageURI() {
		return this.gossipMessageURI;
	}

	@Override
	public Instant timestamp() {
		return this.timestamp;
	}

	public String emitterURI() {
		return this.emitterURI;
	}
	
	public abstract void accept(DistributedBroker visitor);
}
