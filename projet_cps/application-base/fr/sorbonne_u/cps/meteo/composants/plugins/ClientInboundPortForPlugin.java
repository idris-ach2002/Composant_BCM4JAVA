package fr.sorbonne_u.cps.meteo.composants.plugins;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.meteo.composants.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

/**
 * Inbound port ReceivingCI that forwards calls to a ReceivingPlugin
 * installed on the owner component (pluginURI).
 *
 * Pattern identical to MapInboundPortForPlugin in MapWithPlugin.
 */
public class ClientInboundPortForPlugin extends AbstractInboundPort implements ReceivingCI {
	private static final long serialVersionUID = 1L;

	public ClientInboundPortForPlugin(ComponentI owner, String pluginURI) throws Exception {
		super(ReceivingCI.class, owner, pluginURI, null);
		assert owner.isInstalled(pluginURI);
	}

	public ClientInboundPortForPlugin(String uri, ComponentI owner, String pluginURI) throws Exception {
		super(uri, ReceivingCI.class, owner, pluginURI, null);
		assert owner.isInstalled(pluginURI);
	}

	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
		try {
			this.getOwner().handleRequest(
				new AbstractComponent.AbstractService<Void>(this.getPluginURI()) {
					@Override
					public Void call() throws Exception {
						((ReceivingPlugin) this.getServiceProviderReference())
							.handleReceive(channel, message);
						return null;
					}
				}
			);
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		try {
			this.getOwner().handleRequest(
				new AbstractComponent.AbstractService<Void>(this.getPluginURI()) {
					@Override
					public Void call() throws Exception {
						((ReceivingPlugin) this.getServiceProviderReference())
							.handleReceive(channel, messages);
						return null;
					}
				}
			);
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}
