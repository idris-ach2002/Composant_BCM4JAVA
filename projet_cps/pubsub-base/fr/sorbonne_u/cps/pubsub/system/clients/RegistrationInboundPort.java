package fr.sorbonne_u.cps.pubsub.system.clients;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.*;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;

public class RegistrationInboundPort
extends AbstractInboundPort
implements RegistrationCI
{
    private static final long serialVersionUID = 1L;
	protected Broker broker;

    public RegistrationInboundPort(
        String uri,
        ComponentI owner
    ) throws Exception
    {
        super(uri, RegistrationCI.class, owner);
        this.broker = (Broker) owner;
        if(!(owner instanceof Broker)) throw new Exception("Expected a Broker component whithin building RegistrationInboundPort");
    }

	@Override
	public boolean registered(String receptionPortURI) throws RemoteException {
		// TODO Auto-generated method stub
		return false;
	}

	@Override
	public boolean registered(String receptionPortURI, RegistrationClass rc) throws RemoteException {
		// TODO Auto-generated method stub
		return false;
	}

	@Override
	public String register(String receptionPortURI, RegistrationClass rc)
			throws RemoteException, AlreadyRegisteredException {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc)
			throws RemoteException, AlreadyRegisteredException {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public void unregister(String receptionPortURI) throws RemoteException, UnknownIdentifierException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public boolean channelExists(String channel) throws RemoteException {
		// TODO Auto-generated method stub
		return false;
	}

	@Override
	public boolean subscribed(String receptionPortURI, String channel) throws RemoteException, UnknownChannelException {
		// TODO Auto-generated method stub
		return false;
	}

	@Override
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter)
			throws RemoteException, UnknownChannelException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public void unsubscribe(String receptionPortURI, String channel)
			throws RemoteException, UnknownChannelException, NotSubscribedChannelException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public boolean modifyFilter(String receptionPortURI, String channel, MessageFilterI filter)
			throws RemoteException, UnknownChannelException, NotSubscribedChannelException {
		// TODO Auto-generated method stub
		return false;
	}


}
