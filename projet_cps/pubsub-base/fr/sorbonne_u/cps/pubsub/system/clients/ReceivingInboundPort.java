package fr.sorbonne_u.cps.pubsub.system.clients;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.*;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

public class ReceivingInboundPort
extends AbstractInboundPort
implements ReceivingCI
{
    private static final long serialVersionUID = 1L;


	public ReceivingInboundPort(String uri, ComponentI owner) throws Exception
    {
        super(uri, ReceivingCI.class, owner);
    }



	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
        try {
			this.getOwner().handleRequest(
			        o -> {
			            o.traceMessage(
			                "Message reçu sur " + channel +
			                " : " + message + "\n"
			            );
			            return null;
			        }
			    );
		} catch (Exception e) {
			e.printStackTrace();
		}
	}




	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		// TODO Auto-generated method stub
		
	}

}
