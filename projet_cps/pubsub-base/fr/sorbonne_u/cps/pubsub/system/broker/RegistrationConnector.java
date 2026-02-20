package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;

public class RegistrationConnector extends AbstractConnector implements RegistrationCI {

	@Override
	public boolean registered(String receptionPortURI) throws RemoteException {
		return ((RegistrationCI) this.offering).registered(receptionPortURI);
	}

	@Override
	public boolean registered(String receptionPortURI, RegistrationClass rc) throws RemoteException {
		return ((RegistrationCI) this.offering).registered(receptionPortURI, rc);
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc)
			throws RemoteException, AlreadyRegisteredException {
		return ((RegistrationCI) this.offering).register(receptionPortURI, rc);
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws RemoteException, AlreadyRegisteredException {
		return ((RegistrationCI) this.offering).modifyServiceClass(receptionPortURI, rc);
	}

	@Override
	public void unregister(String receptionPortURI) throws RemoteException, UnknownIdentifierException {
		((RegistrationCI) this.offering).unregister(receptionPortURI);
	}

	@Override
	public boolean channelExists(String channel) throws RemoteException {
		return ((RegistrationCI) this.offering).channelExists(channel);
	}

	@Override
	public boolean subscribed(String receptionPortURI, String channel)
			throws RemoteException, UnknownChannelException {
		return ((RegistrationCI) this.offering).subscribed(receptionPortURI, channel);
	}

	@Override
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws RemoteException, UnknownChannelException {
		((RegistrationCI) this.offering).subscribe(receptionPortURI, channel, filter);
	}

	@Override
	public void unsubscribe(String receptionPortURI, String channel)
			throws RemoteException, UnknownChannelException, NotSubscribedChannelException {
		((RegistrationCI) this.offering).unsubscribe(receptionPortURI, channel);
	}

	@Override
	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws RemoteException, UnknownChannelException, NotSubscribedChannelException {
		return ((RegistrationCI) this.offering).modifyFilter(receptionPortURI, channel, filter);
	}
}
