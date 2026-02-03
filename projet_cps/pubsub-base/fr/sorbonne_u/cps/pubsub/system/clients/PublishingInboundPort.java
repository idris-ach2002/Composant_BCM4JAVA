package fr.sorbonne_u.cps.pubsub.system.clients;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

public class PublishingInboundPort
extends AbstractInboundPort
implements PublishingCI
{
    private static final long serialVersionUID = 1L;

	public PublishingInboundPort(String uri, ComponentI owner) throws Exception
    {
        super(uri, PublishingCI.class, owner);
    }

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages)
			throws RemoteException, UnknownChannelException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public void publish(String receptionPortURI, String channel, MessageI message)
			throws RemoteException, UnknownChannelException {
		// TODO Auto-generated method stub
		
	}
}
