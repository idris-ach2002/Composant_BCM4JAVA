package fr.sorbonne_u.cps.pubsub.system.clients;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;

@OfferedInterfaces(offered = { ReceivingCI.class })
@RequiredInterfaces(required = {
    RegistrationCI.class,
    PublishingCI.class
})
public class ClientComponent extends AbstractComponent
{
	public static final String PUBLISHING_INBOUND_URI = "publisher_in_port_uri";
	public static final String RECEIVING_INBOUND_URI = "receiver_in_port_uri";
	public static final String REGISTER_INBOUND_URI = "register_in_port_uri";

    protected ReceivingInboundPort receivingPort;

    protected RegistrationOutboundPort registrationPort;
    protected PublishingOutboundPort publishingPort;

    protected final String clientURI;



    protected ClientComponent(String uri) throws Exception
    {
        super(uri, 1, 0);
        this.clientURI = uri;

        this.receivingPort =
            new ReceivingInboundPort(
                uri + "-receiving-inbound",
                this
            );
        this.receivingPort.publishPort();

        this.registrationPort =
            new RegistrationOutboundPort(
                uri + "-registration-outbound",
                this
            );
        this.registrationPort.publishPort();

        this.publishingPort =
            new PublishingOutboundPort(
                uri + "-publishing-outbound",
                this
            );
        this.publishingPort.publishPort();

        this.toggleTracing();
        this.traceMessage("Client " + uri + " created\n");
    }

    @Override
    public void start() throws ComponentStartException
    {
        super.start();

       /* try {
            // 1Connexion au broker pour Registration
            this.doPortConnection(
                this.registrationPort.getPortURI(),
                Broker.REGISTRATION_INBOUND_URI,
                RegistrationConnector.class.getCanonicalName()
            );

            // 2️⃣ Enregistrement
            String publishingInboundURI =
                this.registrationPort.register(
                    this.receivingPort.getPortURI(),
                    RegistrationCI.RegistrationClass.FREE
                );

            // Connexion Publishing
            this.doPortConnection(
                this.publishingPort.getPortURI(),
                publishingInboundURI,
                PublishingConnector.class.getCanonicalName()
            );

            // Abonnement
            this.registrationPort.subscribe(
                this.receivingPort.getPortURI(),
                "channel0",
                new AcceptAllFilter()
            );

            this.traceMessage(
                "Client " + clientURI +
                " enregistré et abonné\n"
            );

        } catch (Exception e) {
            throw new ComponentStartException(e);
        }*/
    }

    @Override
    public void finalise() throws Exception
    {
        this.doPortDisconnection(this.publishingPort.getPortURI());
        this.doPortDisconnection(this.registrationPort.getPortURI());
        super.finalise();
    }

    @Override
    public void shutdown() throws ComponentShutdownException
    {
        try {
            this.receivingPort.unpublishPort();
            this.registrationPort.unpublishPort();
            this.publishingPort.unpublishPort();
        } catch (Exception e) {
            throw new ComponentShutdownException(e);
        }
        super.shutdown();
    }
}
