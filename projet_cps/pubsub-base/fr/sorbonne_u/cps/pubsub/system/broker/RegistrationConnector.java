package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;

/** Connector forwarding calls of {@link RegistrationCI}. */
public class RegistrationConnector extends AbstractConnector implements RegistrationCI {
	@Override
	public boolean registered(String receptionPortURI) {
		try {
			return ((RegistrationCI) this.offering).registered(receptionPortURI);
		} catch (RemoteException e) {
			e.printStackTrace();
		}
		return false;
	}

	@Override
	public boolean registered(String receptionPortURI, RegistrationClass rc) {
		try {
			return ((RegistrationCI) this.offering).registered(receptionPortURI, rc);
		} catch (RemoteException e) {
			e.printStackTrace();
		}
		return false;
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc)
			throws AlreadyRegisteredException {
		try {
			return ((RegistrationCI) this.offering).register(receptionPortURI, rc);
		} catch (AlreadyRegisteredException | RemoteException e) {
			e.printStackTrace();
		}
		return null;
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws AlreadyRegisteredException {
		try {
			return ((RegistrationCI) this.offering).modifyServiceClass(receptionPortURI, rc);
		} catch (AlreadyRegisteredException | RemoteException e) {
			e.printStackTrace();
		}
		return null;
	}

	@Override
	public void unregister(String receptionPortURI) throws UnknownIdentifierException {
		try {
			((RegistrationCI) this.offering).unregister(receptionPortURI);
		} catch (UnknownIdentifierException | RemoteException e) {
			e.printStackTrace();
		}
	}

	@Override
	public boolean channelExists(String channel) {
		try {
			return ((RegistrationCI) this.offering).channelExists(channel);
		} catch (RemoteException e) {
			e.printStackTrace();
		}
		return false;
	}

	@Override
	public boolean subscribed(String receptionPortURI, String channel) throws UnknownChannelException {
		try {
			return ((RegistrationCI) this.offering).subscribed(receptionPortURI, channel);
		} catch (UnknownChannelException | RemoteException e) {
			e.printStackTrace();
		}
		return false;
	}

	@Override
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownChannelException {
		try {
			((RegistrationCI) this.offering).subscribe(receptionPortURI, channel, filter);
		} catch (UnknownChannelException | RemoteException e) {
			e.printStackTrace();
		}
	}

	@Override
	public void unsubscribe(String receptionPortURI, String channel)
			throws UnknownChannelException, NotSubscribedChannelException {
		try {
			((RegistrationCI) this.offering).unsubscribe(receptionPortURI, channel);
		} catch (UnknownChannelException | NotSubscribedChannelException | RemoteException e) {
			e.printStackTrace();
		}
	}

	@Override
	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws UnknownChannelException, NotSubscribedChannelException {
		try {
			return ((RegistrationCI) this.offering).modifyFilter(receptionPortURI, channel, filter);
		} catch (UnknownChannelException | NotSubscribedChannelException | RemoteException e) {
			e.printStackTrace();
		}
		return false;
	}
}
