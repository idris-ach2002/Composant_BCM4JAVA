package fr.sorbonne_u.cps.pubsub.system.clients;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.*;
import fr.sorbonne_u.cps.pubsub.interfaces.*;

public class RegistrationOutboundPort
extends AbstractOutboundPort
implements RegistrationCI
{
    private static final long serialVersionUID = 1L;

    public RegistrationOutboundPort(String uri, ComponentI owner)
    throws Exception
    {
        super(uri, RegistrationCI.class, owner);
        assert owner != null;
    }

    @Override
    public boolean registered(String receptionPortURI)
    throws RemoteException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .registered(receptionPortURI);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public boolean registered(
        String receptionPortURI,
        RegistrationClass rc
    ) throws RemoteException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .registered(receptionPortURI, rc);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public String register(
        String receptionPortURI,
        RegistrationClass rc
    ) throws RemoteException, AlreadyRegisteredException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .register(receptionPortURI, rc);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public String modifyServiceClass(
        String receptionPortURI,
        RegistrationClass rc
    ) throws RemoteException, AlreadyRegisteredException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .modifyServiceClass(receptionPortURI, rc);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public void unregister(String receptionPortURI)
    throws RemoteException, UnknownIdentifierException
    {
        try {
			((RegistrationCI)this.getConnector())
			    .unregister(receptionPortURI);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public boolean channelExists(String channel)
    throws RemoteException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .channelExists(channel);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public boolean subscribed(
        String receptionPortURI,
        String channel
    ) throws RemoteException, UnknownChannelException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .subscribed(receptionPortURI, channel);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public void subscribe(
        String receptionPortURI,
        String channel,
        MessageFilterI filter
    ) throws RemoteException, UnknownChannelException
    {
        try {
			((RegistrationCI)this.getConnector())
			    .subscribe(receptionPortURI, channel, filter);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }

    @Override
    public void unsubscribe(
        String receptionPortURI,
        String channel
    ) throws RemoteException,
             UnknownChannelException,
             NotSubscribedChannelException
    {
        try {
			((RegistrationCI)this.getConnector())
			    .unsubscribe(receptionPortURI, channel);
		} catch (Exception e) {
			e.printStackTrace();
		}
    }

    @Override
    public boolean modifyFilter(
        String receptionPortURI,
        String channel,
        MessageFilterI filter
    ) throws RemoteException,
             UnknownChannelException,
             NotSubscribedChannelException
    {
        try {
			return ((RegistrationCI)this.getConnector())
			        .modifyFilter(receptionPortURI, channel, filter);
		} catch (Exception e) {
			throw new RemoteException();
		}
    }
}
