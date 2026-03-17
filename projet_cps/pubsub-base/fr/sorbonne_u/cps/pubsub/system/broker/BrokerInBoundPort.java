package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;

public class BrokerInBoundPort extends AbstractInboundPort implements RegistrationCI {
	private static final long serialVersionUID = 1L;

	public BrokerInBoundPort(String uri, ComponentI owner) throws Exception {
		super(uri, RegistrationCI.class, owner);
		assert owner instanceof Broker;
	}

	@Override
	public boolean registered(String receptionPortURI) throws RemoteException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).registered(receptionPortURI));
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean registered(String receptionPortURI, RegistrationClass rc) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).registered(receptionPortURI, rc));
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).register(receptionPortURI, rc));
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).modifyServiceClass(receptionPortURI, rc));
		} catch (UnknownIdentifierException | AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void unregister(String receptionPortURI) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).unregister(receptionPortURI);
				return null;
			});
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean channelExist(String channel) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).channelExist(channel));
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean channelAuthorised(String receptionPortURI, String channel) throws Exception {
		try {
			return this.getOwner().handleRequest(
					o -> ((Broker) o).channelAuthorised(receptionPortURI, channel));
		} catch (UnknownIdentifierException | UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean subscribed(String receptionPortURI, String channel) throws Exception {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).subscribed(receptionPortURI, channel));
		} catch (UnknownIdentifierException | UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).subscribe(receptionPortURI, channel, filter);
				return null;
			});
		} catch (UnknownIdentifierException | UnknownChannelException | UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void unsubscribe(String receptionPortURI, String channel) throws Exception {
		try {
			this.getOwner().handleRequest(o -> {
				((Broker) o).unsubscribe(receptionPortURI, channel);
				return null;
			});
		} catch (UnknownIdentifierException | UnknownChannelException
				| UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter) throws Exception {
		try {
			return this.getOwner().handleRequest(
					o -> ((Broker) o).modifyFilter(receptionPortURI, channel, filter));
		} catch (UnknownIdentifierException | UnknownChannelException
				| UnauthorisedClientException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}