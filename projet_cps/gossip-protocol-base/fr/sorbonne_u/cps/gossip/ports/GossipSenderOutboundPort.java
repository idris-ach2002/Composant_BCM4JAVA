package fr.sorbonne_u.cps.gossip.ports;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.gossip.interfaces.GossipSenderCI;

public class GossipSenderOutboundPort extends AbstractOutboundPort implements GossipSenderCI {
	private static final long serialVersionUID = 1L;

	public GossipSenderOutboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, GossipSenderCI.class, owner);
	}

	public GossipSenderOutboundPort(ComponentI owner) throws Exception {
		super(GossipSenderCI.class, owner);
	}

	@Override
	public void send(GossipMessageI[] gossipMessages) throws Exception {
		((GossipSenderCI) this.getConnector()).send(gossipMessages);
	}
}
