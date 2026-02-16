package fr.sorbonne_u.cps.meteo.composants.plugins;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.meteo.composants.common.ClientOutboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.system.broker.PublishingConnector;

public class PublishingPlugin extends AbstractPlugin {

	private static final long serialVersionUID = 1L;

	private ClientOutboundPort pubOut;
	private String pubOutURI;

	private String brokerPublishingURI;

    public PublishingPlugin(String brokerPublishingURI) {
        this.brokerPublishingURI = brokerPublishingURI;
    }

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(PublishingCI.class);
		this.pubOutURI = AbstractPort.generatePortURI();
		this.pubOut = new ClientOutboundPort(pubOutURI, owner);
		this.pubOut.publishPort();
	}

	@Override
	public void initialise() throws Exception {
		this.getOwner().doPortConnection(this.pubOut.getPortURI(), brokerPublishingURI,
				PublishingConnector.class.getCanonicalName());
		super.initialise();
	}

	@Override
	public synchronized void finalise() throws Exception {
		this.getOwner().doPortDisconnection(this.pubOut.getPortURI());
		super.finalise();
	}
	
	@Override
	public void uninstall() throws Exception {
		this.pubOut.unpublishPort();
		this.pubOut.destroyPort();
		this.removeRequiredInterface(PublishingCI.class);
		super.uninstall();
	}
	
	public ClientOutboundPort getPubOut() {
		return pubOut;
	}

}
