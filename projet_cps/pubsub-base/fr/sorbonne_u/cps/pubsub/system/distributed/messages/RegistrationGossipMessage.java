package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

public class RegistrationGossipMessage extends AbstractDistributedGossipMessage {
	private static final long serialVersionUID = 1L;

	public static enum Kind { REGISTER, MODIFY_SERVICE_CLASS, UNREGISTER }

	public final Kind kind;
	public final String clientReceptionURI;
	public final RegistrationClass registrationClass;

	public RegistrationGossipMessage(String emitterURI, Kind kind, String clientReceptionURI, RegistrationClass registrationClass) {
		super(emitterURI);
		this.kind = kind;
		this.clientReceptionURI = clientReceptionURI;
		this.registrationClass = registrationClass;
	}

	protected RegistrationGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI,
			Kind kind, String clientReceptionURI, RegistrationClass registrationClass) {
		super(gossipMessageURI, timestamp, emitterURI);
		this.kind = kind;
		this.clientReceptionURI = clientReceptionURI;
		this.registrationClass = registrationClass;
	}
	
	@Override
    public void accept(DistributedBroker visitor) {
        visitor.dispatchGossipMessage(this);
    }

	@Override
	public GossipMessageI copyWithNewEmitterURI(String newGossipEmitterURI) {
		return new RegistrationGossipMessage(this.gossipMessageURI, this.timestamp, newGossipEmitterURI,
				this.kind, this.clientReceptionURI, this.registrationClass);
	}
}
