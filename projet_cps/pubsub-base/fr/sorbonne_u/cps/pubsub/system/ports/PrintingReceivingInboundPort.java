package fr.sorbonne_u.cps.pubsub.system.ports;

import java.rmi.RemoteException;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;

/**
 * Simple inbound port for ReceivingCI that prints received messages.
 * Used by publishers (stations/office) just to be able to register.
 */
public class PrintingReceivingInboundPort extends AbstractInboundPort implements ReceivingCI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Create an instance of <code>PrintingReceivingInboundPort</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * post	{@code getClass() == PrintingReceivingInboundPort.class}
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 * @param owner	the owner used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	public PrintingReceivingInboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, ReceivingCI.class, owner);
	}

	/**
	 * Implementation of the inherited <code>receive</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * post	{@code return == null}
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws RemoteException	if the operation cannot be completed.
	 */
	@Override
	public void receive(String channel, MessageI message) throws RemoteException {
		try {
			this.getOwner().handleRequest(o -> {
				o.traceMessage("[" + o.getClass().getSimpleName() + "] received on " + channel + ": "
						+ message.getPayload() + "\n");
				return null;
			});
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	/**
	 * Implementation of the inherited <code>receive</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * pre	{@code java.util.stream.Stream.of(messages).allMatch(e -> e != null)}
	 * post	the received message is submitted to the local receiver logic.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws RemoteException	if the operation cannot be completed.
	 */
	@Override
	public void receive(String channel, MessageI[] messages) throws RemoteException {
		for (MessageI m : messages) {
			receive(channel, m);
		}
	}
}
