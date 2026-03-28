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

public class BrokerPrivilegedInboundPort extends AbstractInboundPort implements PrivilegedClientCI {
	private static final long serialVersionUID = 1L;
	protected final int publishExecutorIndex;
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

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

	@Override
	public boolean hasCreatedChannel(String receptionPortURI, String channel) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).hasCreatedChannel(receptionPortURI, channel));
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean channelQuotaReached(String receptionPortURI) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).channelQuotaReached(receptionPortURI));
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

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
