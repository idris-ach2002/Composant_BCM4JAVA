package fr.sorbonne_u.cps.gossip.ports;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.gossip.interfaces.GossipImplementationI;
import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.gossip.interfaces.GossipReceiverCI;

public class GossipReceiverInboundPort extends AbstractInboundPort implements GossipReceiverCI {
	private static final long serialVersionUID = 1L;
	protected final int executorIndex;

	public GossipReceiverInboundPort(String uri, ComponentI owner) throws Exception {
		this(uri, owner, -1);
	}

	public GossipReceiverInboundPort(String uri, ComponentI owner, int executorIndex) throws Exception {
		super(uri, GossipReceiverCI.class, owner);
		this.executorIndex = executorIndex;
		assert owner instanceof GossipImplementationI;
	}

	@Override
	public void receive(GossipMessageI[] gossipMessages) throws Exception {
		if (this.executorIndex >= 0) {
			this.owner.runTask(this.executorIndex, new AbstractComponent.AbstractTask() {
				@Override
				public void run() {
					try {
						((GossipImplementationI) this.getTaskOwner()).receive(gossipMessages);
					} catch (Throwable e) {
						e.printStackTrace();
					}
				}
			});
		} else {
			this.owner.runTask(new AbstractComponent.AbstractTask() {
				@Override
				public void run() {
					try {
						((GossipImplementationI) this.getTaskOwner()).receive(gossipMessages);
					} catch (Throwable e) {
						e.printStackTrace();
					}
				}
			});
		}
	}
}
