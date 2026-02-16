package fr.sorbonne_u.cps.meteo.composants.plugins.client;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.meteo.composants.plugins.ClientInboundPortForPlugin;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

/**
 * Base receiving plugin.
 *
 * - Owns an inbound ReceivingCI port (for broker -> client deliveries)
 * - Port forwards to this plugin (via pluginURI)
 * - Subclasses implement processOne(...) to define client-specific handling
 */
public abstract class ReceivingPlugin extends AbstractPlugin {
	private static final long serialVersionUID = 1L;

	protected ReceivingCI inPort;      // inbound port instance
	protected String inPortURI;

	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addOfferedInterface(ReceivingCI.class);
	}

	@Override
	public void initialise() throws Exception {
		this.inPortURI = AbstractPort.generatePortURI();

		// IMPORTANT: inbound port for plugin, not the old hard-wired ClientInboundPort
		this.inPort = new ClientInboundPortForPlugin(this.inPortURI, this.getOwner(), this.getPluginURI());
		((ClientInboundPortForPlugin) this.inPort).publishPort();

		super.initialise();
	}

	@Override
	public void uninstall() throws Exception {
		try {
			((ClientInboundPortForPlugin) this.inPort).unpublishPort();
			((ClientInboundPortForPlugin) this.inPort).destroyPort();
		} finally {
			this.removeOfferedInterface(ReceivingCI.class);
			super.uninstall();
		}
	}

	/** URI du port inbound ReceivingCI à donner au broker lors du register. */
	public String getInboundPortURI() {
		return this.inPortURI;
	}

	// ------------------------------------------------------------
	// Called by ClientInboundPortForPlugin (inside owner thread)
	// ------------------------------------------------------------

	public final void handleReceive(String channel, MessageI message) throws Exception {
		this.processOne(channel, message);
	}

	public final void handleReceive(String channel, MessageI[] messages) throws Exception {
		if (messages == null) return;
		for (MessageI m : messages) {
			this.processOne(channel, m);
		}
	}

	/**
	 * Client-specific processing. This is where we make it polymorphic:
	 * - Eolienne: acceptWindData + computeResultingWind, alert handling, etc.
	 * - Another client: store, display, aggregate, trigger actions...
	 */
	protected abstract void processOne(String channel, MessageI message) throws Exception;
}
