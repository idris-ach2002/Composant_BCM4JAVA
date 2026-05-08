package fr.sorbonne_u.cps.prodcons.plugins;

// Copyright Jacques Malenfant, Sorbonne Universite.
// Jacques.Malenfant@lip6.fr
//
// This software is a computer program whose purpose is to provide a
// basic component programming model to program with components
// distributed applications in the Java programming language.
//
// This software is governed by the CeCILL-C license under French law and
// abiding by the rules of distribution of free software.  You can use,
// modify and/ or redistribute the software under the terms of the
// CeCILL-C license as circulated by CEA, CNRS and INRIA at the following
// URL "http://www.cecill.info".
//
// As a counterpart to the access to the source code and  rights to copy,
// modify and redistribute granted by the license, users are provided only
// with a limited warranty  and the software's author,  the holder of the
// economic rights,  and the successive licensors  have only  limited
// liability. 
//
// In this respect, the user's attention is drawn to the risks associated
// with loading,  using,  modifying and/or developing or reproducing the
// software by the user in light of its specific status of free software,
// that may mean  that it is complicated to manipulate,  and  that  also
// therefore means  that it is reserved for developers  and  experienced
// professionals having in-depth computer knowledge. Users are therefore
// encouraged to load and test the software's suitability as regards their
// requirements in conditions enabling the security of their systems and/or 
// data to be ensured and,  more generally, to use and operate it in the 
// same conditions as regards security. 
//
// The fact that you are presently reading this means that you have had
// knowledge of the CeCILL-C license and that you accept its terms.

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.exceptions.BCMException;
import fr.sorbonne_u.components.exceptions.BCMRuntimeException;
import fr.sorbonne_u.components.reflection.connectors.ReflectionConnector;
import fr.sorbonne_u.components.reflection.interfaces.ReflectionCI;
import fr.sorbonne_u.components.reflection.ports.ReflectionOutboundPort;
import fr.sorbonne_u.cps.prodcons.connections.BulkBoundedBufferPuttingConnector;
import fr.sorbonne_u.cps.prodcons.connections.BulkBoundedBufferPuttingOutboundPort;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI;
import fr.sorbonne_u.exceptions.PreconditionException;

// -----------------------------------------------------------------------------
/**
 * The class <code>BulkBoundedBufferProducerPlugin</code> implements a plug-in
 * providing the producer role in a producer/consumer pattern in BCM4Java,
 * which requires the component interface {@code BulkBoundedBufferPuttingCI<T>}.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p>
 * A component in the producer role is only putting data items in the bounded
 * buffer. As such it implements the interface
 * {@code BulkBoundedBufferPuttingI<T>} to
 * provide the services to its owner component and it requires the component
 * interface {@code BulkBoundedBufferPuttingCI<T>} to connect to the
 * {@code BulkBoundedBuffer<T>} component.
 * </p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-03-06</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
public class			BulkBoundedBufferProducerPlugin<T>
extends		AbstractPlugin
implements	BulkBoundedBufferPuttingI<T>
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	private static final long							serialVersionUID = 1L;

	/** URI of the reflection inbound port of a component offering the
	 *  component interface {@code BulkBoundedBufferPuttingCI}.				*/
	protected String									reflectionInboundPortURI;
	/** outbound port requiring the component interface
	 *  {@code BulkBoundedBufferPuttingCI}.									*/
	protected BulkBoundedBufferPuttingOutboundPort<T>	puttingOutboundPort;

	/** true if the required interface has been added to the owner by
	 *  this plug-in, otherwise false.										*/
	protected boolean									requiredInterfaceAdded;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a plug-in instance.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	public				BulkBoundedBufferProducerPlugin()
	{
		super();

		this.requiredInterfaceAdded = false;
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractPlugin#installOn(fr.sorbonne_u.components.ComponentI)
	 */
	@Override
	public void			installOn(ComponentI owner) throws Exception
	{
		super.installOn(owner);

		if (!this.getOwner().isRequiredInterface(
											BulkBoundedBufferPuttingCI.class)) {
			this.addRequiredInterface(BulkBoundedBufferPuttingCI.class);
			this.requiredInterfaceAdded = true;
		}
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractPlugin#initialise()
	 */
	@Override
	public void			initialise() throws Exception
	{
		super.initialise();

		assert	this.reflectionInboundPortURI != null :
				new BCMException("this.puttingInboundPortURI != null");

		this.puttingOutboundPort =
				new BulkBoundedBufferPuttingOutboundPort<>(this.getOwner());
		this.puttingOutboundPort.publishPort();

		boolean reflectionCIAdded = false;
		if (!this.getOwner().isRequiredInterface(ReflectionCI.class)) {
			this.addRequiredInterface(ReflectionCI.class);
			reflectionCIAdded = true;
		}

		ReflectionOutboundPort rop =
				new ReflectionOutboundPort(getOwner());
		rop.publishPort();
		this.getOwner().doPortConnection(
				rop.getPortURI(),
				this.reflectionInboundPortURI,
				ReflectionConnector.class.getCanonicalName());

		String[] uris = rop.findInboundPortURIsFromInterface(
											BulkBoundedBufferPuttingCI.class);
		assert	uris != null && uris.length > 0 :
				new BCMRuntimeException(
						"no inbound port offering "
						+ BulkBoundedBufferPuttingCI.class.getSimpleName());

		if (reflectionCIAdded) {
			this.removeRequiredInterface(ReflectionCI.class);
		}

		this.getOwner().doPortConnection(
				this.puttingOutboundPort.getPortURI(),
				uris[0], 
				BulkBoundedBufferPuttingConnector.class.getCanonicalName());
	}

	/**
	 * @see fr.sorbonne_u.components.PluginI#finalise()
	 */
	@Override
	public void			finalise() throws Exception
	{
		this.getOwner().doPortDisconnection(
									this.puttingOutboundPort.getPortURI());
		this.puttingOutboundPort.unpublishPort();
		
		super.finalise();
	}

	/**
	 * @see fr.sorbonne_u.components.PluginI#uninstall()
	 */
	@Override
	public void			uninstall() throws Exception
	{
		if (this.requiredInterfaceAdded) {
			this.removeRequiredInterface(BulkBoundedBufferPuttingCI.class);
		}
		this.puttingOutboundPort.destroyPort();
		
		super.uninstall();
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * set the URI of the reflection inbound port of the component offering the
	 * component interface {@code BulkBoundedBufferPuttingCI<T>}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code puttingInboundPortURI != null && !puttingInboundPortURI.isEmpty()}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	URI of the inbound port of the component offering the component interface {@code BulkBoundedBufferPuttingCI<T>}.
	 */
	public void			setInboundPortURI(String reflectionInboundPortURI)
	{
		assert	reflectionInboundPortURI != null
										&& !reflectionInboundPortURI.isEmpty() :
				new PreconditionException(
						"reflectionInboundPortURI != null && "
						+ "!reflectionInboundPortURI.isEmpty()");

		this.reflectionInboundPortURI = reflectionInboundPortURI;
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#capacity()
	 */
	@Override
	public int			capacity()
	{
		try {
			assert	this.puttingOutboundPort != null &&
										this.puttingOutboundPort.connected() :
					new BCMException(
							"this.puttingOutboundPort != null && "
							+ "this.puttingOutboundPort.connected()");

			return this.puttingOutboundPort.capacity();
		} catch (Exception e) {
			throw new BCMRuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#clear()
	 */
	@Override
	public void			clear()
	{
		try {
			assert	this.puttingOutboundPort != null &&
										this.puttingOutboundPort.connected() :
					new BCMException(
							"this.puttingOutboundPort != null && "
							+ "this.puttingOutboundPort.connected()");

			this.puttingOutboundPort.clear();
		} catch (Exception e) {
			throw new BCMRuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#size()
	 */
	@Override
	public int			size()
	{
		try {
			assert	this.puttingOutboundPort != null &&
										this.puttingOutboundPort.connected() :
					new BCMException(
							"this.puttingOutboundPort != null && "
							+ "this.puttingOutboundPort.connected()");

			return this.puttingOutboundPort.size();
		} catch (Exception e) {
			throw new BCMRuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#put(java.lang.Object)
	 */
	@Override
	public void			put(T element) throws InterruptedException
	{
		try {
			assert	this.puttingOutboundPort != null &&
										this.puttingOutboundPort.connected() :
					new BCMException(
							"this.puttingOutboundPort != null && "
							+ "this.puttingOutboundPort.connected()");

			this.puttingOutboundPort.put(element);
		} catch (Exception e) {
			throw new BCMRuntimeException(e);
		}
	}
}
// -----------------------------------------------------------------------------
