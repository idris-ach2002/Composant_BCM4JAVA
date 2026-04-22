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

public class BrokerPublishingInboundPort extends AbstractInboundPort implements PublishingCI {
	private static final long serialVersionUID = 1L;
	protected final int executorIndex;
	protected final AbnormalTerminationNotificationOutboundPort notificationPort;

	public BrokerPublishingInboundPort(
			String uri,
			int executorIndex,
			ComponentI owner,
			AbnormalTerminationNotificationOutboundPort notificationPort) throws Exception {
		super(uri, PublishingCI.class, owner);
		this.executorIndex = executorIndex;
		this.notificationPort = notificationPort;
	}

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
