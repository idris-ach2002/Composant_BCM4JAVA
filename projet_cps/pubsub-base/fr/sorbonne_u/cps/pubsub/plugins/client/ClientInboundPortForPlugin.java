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
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the receiving plugin associated with this instance.
	 */
	protected final ReceivingPlugin receivingPlugin;
	/**
	 * Attribute storing the executor index associated with this instance.
	 */
	protected final int executorIndex;

	/**
	 * Create an instance of <code>ClientInboundPortForPlugin</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param owner	the owner used by this operation.
	 * @param pluginURI	the plugin uri used by this operation.
	 * @param receivingPlugin	the receiving plugin used by this operation.
	 * @param executorIndex	the executor index used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Create an instance of <code>ClientInboundPortForPlugin</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 * @param owner	the owner used by this operation.
	 * @param pluginURI	the plugin uri used by this operation.
	 * @param receivingPlugin	the receiving plugin used by this operation.
	 * @param executorIndex	the executor index used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>trace</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param msg	the msg used by this operation.
	 */
	protected void trace(String msg) {
		try {
			if (this.getOwner() != null) {
				this.getOwner().traceMessage("[ClientInboundPortForPlugin] " + msg + "\n");
			}
		} catch (Exception e) {
			// best effort only
		}
	}

	/**
	 * Implementation of the inherited <code>receive</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws RemoteException	if the operation cannot be completed.
	 */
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

	/**
	 * Implementation of the inherited <code>receive</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws RemoteException	if the operation cannot be completed.
	 */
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
