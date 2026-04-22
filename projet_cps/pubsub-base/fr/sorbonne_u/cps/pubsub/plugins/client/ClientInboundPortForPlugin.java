package fr.sorbonne_u.cps.pubsub.plugins.client;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

/**
 * Inbound port offering {@link ReceivingCI} that forwards calls to a
 * {@link ReceivingPlugin} using BCM asynchronous tasks.
 */
public class ClientInboundPortForPlugin extends AbstractInboundPort implements ReceivingCI {
	private static final long serialVersionUID = 1L;

	protected final ReceivingPlugin receivingPlugin;
	protected final int executorIndex;

	public ClientInboundPortForPlugin(
			ComponentI owner,
			String pluginURI,
			ReceivingPlugin receivingPlugin,
			int executorIndex) throws Exception {
		super(ReceivingCI.class, owner, pluginURI, null);
		assert owner.isInstalled(pluginURI);
		this.receivingPlugin = receivingPlugin;
		this.executorIndex = executorIndex;
	}

	public ClientInboundPortForPlugin(
			String uri,
			ComponentI owner,
			String pluginURI,
			ReceivingPlugin receivingPlugin,
			int executorIndex) throws Exception {
		super(uri, ReceivingCI.class, owner, pluginURI, null);
		assert owner.isInstalled(pluginURI);
		this.receivingPlugin = receivingPlugin;
		this.executorIndex = executorIndex;
	}

	protected void trace(String msg) {
		try {
			if (this.getOwner() != null) {
				this.getOwner().traceMessage("[ClientInboundPortForPlugin] " + msg + "\n");
			}
		} catch (Exception e) {
			// best effort only
		}
	}

	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
		try {
			this.trace("submit async receive one channel=" + channel);
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					this.trace("run async receive one channel=" + channel);
					this.receivingPlugin.receive(channel, message);
				} catch (Throwable t) {
					this.trace("async receive one failed channel=" + channel + " ex=" + t);
					t.printStackTrace();
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		try {
			this.trace("submit async receive batch channel=" + channel + " size="
					+ (messages == null ? 0 : messages.length));
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					this.trace("run async receive batch channel=" + channel + " size="
							+ (messages == null ? 0 : messages.length));
					this.receivingPlugin.receive(channel, messages);
				} catch (Throwable t) {
					this.trace("async receive batch failed channel=" + channel + " ex=" + t);
					t.printStackTrace();
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}
