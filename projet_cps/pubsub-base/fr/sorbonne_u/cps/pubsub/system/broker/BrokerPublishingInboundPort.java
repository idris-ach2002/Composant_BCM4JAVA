package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

public class BrokerPublishingInboundPort extends AbstractInboundPort implements PublishingCI {
	private static final long serialVersionUID = 1L;
	protected final int executorIndex;

	public BrokerPublishingInboundPort(String uri, int executorIndex, ComponentI owner) throws Exception {
		super(uri, PublishingCI.class, owner);
		this.executorIndex = executorIndex;
	}

	@Override
	public void publish(String receptionPortURI, String channel, MessageI message) throws Exception {
		try {
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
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
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					((Broker) o).asyncPublishAndNotify(
							receptionPortURI,
							channel,
							message,
							notificationInbounhdPortURI);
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
			ArrayList<MessageI> messages,
			String notificationInbounhdPortURI) throws Exception {
		try {
			this.getOwner().runTask(this.executorIndex, o -> {
				try {
					((Broker) o).asyncPublishAndNotify(
							receptionPortURI,
							channel,
							messages,
							notificationInbounhdPortURI);
				} catch (Exception e) {
					e.printStackTrace();
				}
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}
