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
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

/**
 * The class <code>BrokerPrivilegedInboundPort</code> implements one component of the CPS publish/subscribe application.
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
public class BrokerPrivilegedInboundPort extends AbstractInboundPort implements PrivilegedClientCI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;
	/**
	 * Owner executor used to process privileged broker requests.
	 */
	protected final int publishExecutorIndex;
	/**
	 * Notification port used to report abnormal privileged-task termination.
	 */
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	/**
	 * Create an instance of <code>BrokerPrivilegedInboundPort</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code publishExecutorIndex >= 0}
	 * pre	{@code owner != null}
	 * pre	{@code notificationPort != null}
	 * post	{@code this.publishExecutorIndex == publishExecutorIndex}
	 * post	{@code this.notificationPort == notificationPort}
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 * @param publishExecutorIndex	the publish executor index used by this operation.
	 * @param owner	the owner used by this operation.
	 * @param notificationPort	the notification port used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	public BrokerPrivilegedInboundPort(
			String uri,
			int publishExecutorIndex,
			ComponentI owner,
			AbnormalTerminationNotificationOutboundPort notificationPort) throws Exception {
		super(uri, PrivilegedClientCI.class, owner);
		this.publishExecutorIndex = publishExecutorIndex;
		this.notificationPort = notificationPort;
		assert owner instanceof Broker;
	}

	/**
	 * Implementation of the inherited <code>hasCreatedChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return == (this.getOwner().handleRequest(o -> ((Broker) o).hasCreatedChannel(receptionPortURI, channel)))}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean hasCreatedChannel(String receptionPortURI, String channel) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).hasCreatedChannel(receptionPortURI, channel));
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>channelQuotaReached</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * post	{@code return == (this.getOwner().handleRequest(o -> ((Broker) o).channelQuotaReached(receptionPortURI)))}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean channelQuotaReached(String receptionPortURI) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).channelQuotaReached(receptionPortURI));
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>createChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code autorisedUsers != null}
	 * post	{@code channelExist(channel)}
	 * post	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param autorisedUsers	the autorised users used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void createChannel(String receptionPortURI, String channel, String autorisedUsers) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).createChannel(receptionPortURI, channel, autorisedUsers);
				return null;
			});
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>modifyAuthorisedUsers</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code autorisedUsers != null}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code return == null}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param autorisedUsers	the autorised users used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String autorisedUsers) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).modifyAuthorisedUsers(receptionPortURI, channel, autorisedUsers);
				return null;
			});
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>destroyChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code !isAcceptingPublications(channel) || !channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannel(String receptionPortURI, String channel) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).destroyChannel(receptionPortURI, channel);
				return null;
			});
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>destroyChannelNow</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code !channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannelNow(String receptionPortURI, String channel) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).destroyChannelNow(receptionPortURI, channel);
				return null;
			});
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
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
			this.getOwner().runTask(this.publishExecutorIndex, o -> {
				try {
					((Broker) o).traceMessage("[BrokerPrivilegedInboundPort] inbound publish one channel=" + channel + "\n");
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
			this.getOwner().runTask(this.publishExecutorIndex, o -> {
				try {
					((Broker) o).traceMessage("[BrokerPrivilegedInboundPort] inbound publish batch channel=" + channel + " size=" + (messages == null ? 0 : messages.size()) + "\n");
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
			this.getOwner().runTask(this.publishExecutorIndex, o -> {
				try {
					((BCM4JavaComponentThread) Thread.currentThread()).setServiceInvocationInfo(
							this.notificationPort,
							notificationInbounhdPortURI,
							PrivilegedClientCI.class,
							portURI,
							"asyncPublishAndNotify",
							new Serializable[] { receptionPortURI, channel, message });
					((Broker) o).traceMessage("[BrokerPrivilegedInboundPort] inbound async publish one channel=" + channel + "\n");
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
			this.getOwner().runTask(this.publishExecutorIndex, o -> {
				try {
					((BCM4JavaComponentThread) Thread.currentThread()).setServiceInvocationInfo(
							this.notificationPort,
							notificationInbounhdPortURI,
							PrivilegedClientCI.class,
							portURI,
							"asyncPublishAndNotify",
							new Serializable[] { receptionPortURI, channel, messages });
					((Broker) o).traceMessage("[BrokerPrivilegedInboundPort] inbound async publish batch channel=" + channel + " size=" + (messages == null ? 0 : messages.size()) + "\n");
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
