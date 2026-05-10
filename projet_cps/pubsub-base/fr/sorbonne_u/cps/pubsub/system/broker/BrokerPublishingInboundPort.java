package fr.sorbonne_u.cps.pubsub.system.broker;

import java.io.Serializable;
import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.exceptions.BCMRuntimeException;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.components.tasks_management.BCM4JavaComponentThread;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationOutboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

/**
 * The class <code>BrokerPublishingInboundPort</code> implements one component of the CPS publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
public class BrokerPublishingInboundPort extends AbstractInboundPort implements PublishingCI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;
	/**
	 * Owner executor used to enqueue publication requests asynchronously.
	 */
	protected final int executorIndex;
	/**
	 * Notification port used to report abnormal publication-task termination.
	 */
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	/**
	 * Create an instance of <code>BrokerPublishingInboundPort</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code executorIndex >= 0}
	 * pre	{@code owner != null}
	 * pre	{@code notificationPort != null}
	 * post	{@code this.executorIndex == executorIndex}
	 * post	{@code this.notificationPort == notificationPort}
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 * @param executorIndex	the executor index used by this operation.
	 * @param owner	the owner used by this operation.
	 * @param notificationPort	the notification port used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	public BrokerPublishingInboundPort(
			String uri,
			int executorIndex,
			ComponentI owner,
			AbnormalTerminationNotificationOutboundPort notificationPort) throws Exception {
		super(uri, PublishingCI.class, owner);
		this.executorIndex = executorIndex;
		this.notificationPort = notificationPort;
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void publish(String receptionPortURI, String channel, MessageI message) throws Exception {
		try {
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					((Broker) o).traceMessage("[BrokerPublishingInboundPort] inbound publish one channel=" + channel + "\n");
					((Broker) o).publish(receptionPortURI, channel, message);
				} catch (Exception e) {
					e.printStackTrace();
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages) throws Exception {
		try {
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					((Broker) o).traceMessage("[BrokerPublishingInboundPort] inbound publish batch channel=" + channel + " size=" + (messages == null ? 0 : messages.size()) + "\n");
					((Broker) o).publish(receptionPortURI, channel, messages);
				} catch (Exception e) {
					e.printStackTrace();
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * pre	{@code notificationInbounhdPortURI != null && !notificationInbounhdPortURI.isEmpty()}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @param notificationInbounhdPortURI	the notification inbounhd port uri used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			MessageI message,
			String notificationInbounhdPortURI) throws Exception {
		try {
			final String portURI = this.getPortURI();
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					((BCM4JavaComponentThread) Thread.currentThread()).setServiceInvocationInfo(
							this.notificationPort,
							notificationInbounhdPortURI,
							PublishingCI.class,
							portURI,
							"asyncPublishAndNotify",
							new Serializable[] { receptionPortURI, channel, message });
					((Broker) o).traceMessage("[BrokerPublishingInboundPort] inbound async publish one channel=" + channel + "\n");
					((Broker) o).asyncPublishAndNotify(receptionPortURI, channel, message, notificationInbounhdPortURI);
				} catch (Exception e) {
					throw new BCMRuntimeException(e);
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * pre	{@code notificationInbounhdPortURI != null && !notificationInbounhdPortURI.isEmpty()}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @param notificationInbounhdPortURI	the notification inbounhd port uri used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			ArrayList<MessageI> messages,
			String notificationInbounhdPortURI) throws Exception {
		try {
			final String portURI = this.getPortURI();
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					((BCM4JavaComponentThread) Thread.currentThread()).setServiceInvocationInfo(
							this.notificationPort,
							notificationInbounhdPortURI,
							PublishingCI.class,
							portURI,
							"asyncPublishAndNotify",
							new Serializable[] { receptionPortURI, channel, messages });
					((Broker) o).traceMessage("[BrokerPublishingInboundPort] inbound async publish batch channel=" + channel + " size=" + (messages == null ? 0 : messages.size()) + "\n");
					((Broker) o).asyncPublishAndNotify(receptionPortURI, channel, messages, notificationInbounhdPortURI);
				} catch (Exception e) {
					throw new BCMRuntimeException(e);
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}
