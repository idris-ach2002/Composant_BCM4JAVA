package fr.sorbonne_u.cps.pubsub.system.clients;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.*;

public class PublishingOutboundPort
extends AbstractOutboundPort
implements PublishingCI
{
    private static final long serialVersionUID = 1L;

    public PublishingOutboundPort(String uri, ComponentI owner)
    throws Exception
    {
        super(uri, PublishingCI.class, owner);
        assert owner != null;
    }

    @Override
    public void publish(
        String receptionPortURI,
        String channel,
        MessageI message
    ) throws RemoteException, UnknownChannelException
    {
        try {
			((PublishingCI)this.getConnector())
			    .publish(receptionPortURI, channel, message);
		} catch (Exception e) {
			e.printStackTrace();
		}
    }

    @Override
    public void publish(
        String receptionPortURI,
        String channel,
        ArrayList<MessageI> messages
    ) throws RemoteException, UnknownChannelException
    {
        try {
			((PublishingCI)this.getConnector())
			    .publish(receptionPortURI, channel, messages);
		} catch (Exception e) {
			e.printStackTrace();
		}
    }
}
