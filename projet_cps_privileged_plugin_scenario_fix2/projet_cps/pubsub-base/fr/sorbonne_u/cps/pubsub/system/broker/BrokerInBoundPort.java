package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;

/**
 * Inbound port exposing {@link RegistrationCI}.
 * Delegates calls to the Broker component using handleRequest(...)
 * so that execution happens in the owner component thread.
 */
public class BrokerInBoundPort extends AbstractInboundPort implements RegistrationCI
{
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
	public boolean registered(String receptionPortURI, RegistrationClass rc) throws RemoteException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).registered(receptionPortURI, rc));
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc)
			throws RemoteException, AlreadyRegisteredException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).register(receptionPortURI, rc));
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws RemoteException, AlreadyRegisteredException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).modifyServiceClass(receptionPortURI, rc));
		} catch (AlreadyRegisteredException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void unregister(String receptionPortURI)
			throws RemoteException, UnknownIdentifierException {
		try {
			this.getOwner().handleRequest(o -> { ((Broker) o).unregister(receptionPortURI); return null; });
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean channelExists(String channel) throws RemoteException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).channelExists(channel));
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean subscribed(String receptionPortURI, String channel)
			throws RemoteException, UnknownChannelException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).subscribed(receptionPortURI, channel));
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws RemoteException, UnknownChannelException {
		try {
			this.getOwner().handleRequest(o -> { ((Broker) o).subscribe(receptionPortURI, channel, filter); return null; });
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void unsubscribe(String receptionPortURI, String channel)
			throws RemoteException, UnknownChannelException, NotSubscribedChannelException {
		try {
			this.getOwner().handleRequest(o -> { ((Broker) o).unsubscribe(receptionPortURI, channel); return null; });
		} catch (UnknownChannelException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws RemoteException, UnknownChannelException, NotSubscribedChannelException {
		try {
			return this.getOwner().handleRequest(o -> ((Broker) o).modifyFilter(receptionPortURI, channel, filter));
		} catch (UnknownChannelException | NotSubscribedChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}
