package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

public class BrokerPrivilegedInboundPort extends AbstractInboundPort implements PrivilegedClientCI {
	private static final long serialVersionUID = 1L;
	protected final int publishExecutorIndex;

	public BrokerPrivilegedInboundPort(String uri, int publishExecutorIndex, ComponentI owner) throws Exception {
		super(uri, PrivilegedClientCI.class, owner);
		this.publishExecutorIndex = publishExecutorIndex;
		assert owner instanceof Broker;
	}

	@Override
	public boolean hasCreatedChannel(String receptionPortURI, String channel) throws Exception {
		try {
			return this.getOwner().handleRequest(
					o -> ((Broker) o).hasCreatedChannel(receptionPortURI, channel));
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean channelQuotaReached(String receptionPortURI) throws Exception {
		try {
			return this.getOwner().handleRequest(
					o -> ((Broker) o).channelQuotaReached(receptionPortURI));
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
	public boolean isAuthorisedUser(String channel, String uri) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).isAuthorisedUser(channel, uri));
		} catch (Exception e) {
			if (e instanceof RemoteException) throw e;
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String autorisedUsers)
	throws Exception {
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
	public void removeAuthorisedUsers(String receptionPortURI, String channel, String regularExpression)
	throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).removeAuthorisedUsers(receptionPortURI, channel, regularExpression);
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
		this.publish(receptionPortURI, channel, message);
	}

	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			ArrayList<MessageI> messages,
			String notificationInbounhdPortURI) throws Exception {
		this.publish(receptionPortURI, channel, messages);
	}
}
