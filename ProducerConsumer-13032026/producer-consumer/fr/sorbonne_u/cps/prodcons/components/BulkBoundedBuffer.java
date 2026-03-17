package fr.sorbonne_u.cps.prodcons.components;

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

import java.util.concurrent.ArrayBlockingQueue;
import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.reflection.interfaces.ReflectionCI;
import fr.sorbonne_u.cps.prodcons.connections.BulkBoundedBufferTakingInboundPort;
import fr.sorbonne_u.cps.prodcons.connections.BulkBoundedBufferPuttingInboundPort;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI;
import fr.sorbonne_u.exceptions.PostconditionException;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.URIGenerator;
import java.util.ArrayList;

// -----------------------------------------------------------------------------
/**
 * The class <code>BulkBoundedBuffer</code> implements a BCM4Java component
 * similar to a Java ArrayBlockingQueue except that it does not guarantee a
 * FIFO policy for data items but it automatically returns a bulk of available
 * entries each time it is called on {@code take}; the bulk maximum size
 * (maximum number of entries returned on {@code take}) is set at creation time.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code queue != null}
 * invariant	{@code capacity > 0}
 * invariant	{@code bulkSize > 0 && bulkSize <= capacity}
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-02-26</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
@OfferedInterfaces(offered = {	BulkBoundedBufferTakingCI.class,
								BulkBoundedBufferPuttingCI.class })
public class			BulkBoundedBuffer<T>
extends		AbstractComponent
implements	BulkBoundedBufferPuttingI<T>,
			BulkBoundedBufferTakingI<T>
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	/** when true, trace component activities.								*/
	public static boolean					VERBOSE = true;
	/** when true, provide debugging traces.								*/
	public static boolean					DEBUG = false;

	/** standard URI of the bounded buffer taking inbound port.				*/
	public static final String 			TAKING_INBOUND_PORT_URI = "TAKING";
	/** standard URI of the bounded buffer putting inbound port.			*/
	public static final String			PUTTING_INBOUND_PORT_URI = "PUTTING";

	/** blocking queue that will contain the values.						*/
	protected final ArrayBlockingQueue<T>	boundedBuffer;
	/** capacity of the bounded buffer in number of individual elements.	*/
	protected final int						capacity;
	/** maximum number of elements drained from the bounded buffer at
	 *  each take.															*/
	protected final int						bulkSize;

	/** inbound port offering the component interface
	 * {@code BulkBoundedBufferTakingCI<T>}.								*/
	protected final BulkBoundedBufferTakingInboundPort<T>	takingInboundPort;
	/**	inbound port offering the component interface
	 * {@code BulkBoundedBufferPuttingCI<T>}.								*/
	protected final BulkBoundedBufferPuttingInboundPort<T>	puttingInboundPort;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a bulk bounded buffer.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code capacity > 0}
	 * pre	{@code bulkSize > 0 && bulkSize <= capacity}
	 * post	{@code capacity() == capacity}
	 * post	{@code bulkSize() == bulkSize}
	 * </pre>
	 *
	 * @param capacity		capacity of the bounded buffer in number of individual elements.
	 * @param bulkSize		maximum number of elements drained from the bounded buffer at each take.
	 * @throws Exception	<i>to do</i>.
	 */
	protected			BulkBoundedBuffer(
		int capacity,
		int bulkSize
		) throws Exception
	{
		this(URIGenerator.generateURIwithPrefix(ReflectionCI.class.getSimpleName()),
			 TAKING_INBOUND_PORT_URI, PUTTING_INBOUND_PORT_URI, capacity, bulkSize);
	}

	/**
	 * create a bulk bounded buffer.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code takingInboundPortURI != null && !takingInboundPortURI.isEmpty()}
	 * pre	{@code puttingInboundPortURI != null && !puttingInboundPortURI.isEmpty()}
	 * pre	{@code capacity > 0}
	 * pre	{@code bulkSize > 0 && bulkSize <= capacity}
	 * post	{@code capacity() == capacity}
	 * post	{@code bulkSize() == bulkSize}
	 * </pre>
	 *
	 * @param takingInboundPortURI	URI of the inbound port offering the component interface {@code BulkBoundedBufferTakingCI}.
	 * @param puttingInboundPortURI	URI of the inbound port offering the component interface {@code BulkBoundedBufferPuttingCI}.
	 * @param capacity				capacity of the bounded buffer in number of individual elements.
	 * @param bulkSize				maximum number of elements drained from the bounded buffer at each take.
	 * @throws Exception			<i>to do</i>.
	 */
	protected			BulkBoundedBuffer(
		String takingInboundPortURI,
		String puttingInboundPortURI,
		int capacity,
		int bulkSize
		) throws Exception
	{
		this(URIGenerator.generateURIwithPrefix(ReflectionCI.class.getSimpleName()),
			 takingInboundPortURI, puttingInboundPortURI, capacity, bulkSize);
	}

	/**
	 * create a bulk blocking queue.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code takingInboundPortURI != null && !takingInboundPortURI.isEmpty()}
	 * pre	{@code puttingInboundPortURI != null && !puttingInboundPortURI.isEmpty()}
	 * pre	{@code capacity > 0}
	 * pre	{@code bulkSize > 0 && bulkSize <= capacity}
	 * post	{@code capacity() == capacity}
	 * post	{@code bulkSize() == bulkSize}
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	URI of the inbound port offering the component interface {@code ReflectionCI}.
	 * @param takingInboundPortURI		URI of the inbound port offering the component interface {@code BulkBoundedBufferTakingCI}.
	 * @param puttingInboundPortURI		URI of the inbound port offering the component interface {@code BulkBoundedBufferPuttingCI}.
	 * @param capacity					capacity of the bounded buffer in number of individual elements.
	 * @param bulkSize					maximum number of elements drained from the bounded buffer at each take.
	 * @throws Exception				<i>to do</i>.
	 */
	protected			BulkBoundedBuffer(
		String reflectionInboundPortURI, 
		String takingInboundPortURI,
		String puttingInboundPortURI,
		int capacity,
		int bulkSize
		) throws Exception
	{
		// passive component
		super(reflectionInboundPortURI, 0, 0);

		// Preconditions checking
		assert	takingInboundPortURI != null && !takingInboundPortURI.isEmpty() :
				new PreconditionException(
						"takingInboundPortURI != null && "
						+ "!takingInboundPortURI.isEmpty()");
		assert	puttingInboundPortURI != null && !puttingInboundPortURI.isEmpty() :
				new PreconditionException(
						"puttingInboundPortURI != null && "
						+ "!puttingInboundPortURI.isEmpty()");
		assert	capacity > 0 : new PreconditionException("capacity > 0");
		assert	bulkSize > 0 && bulkSize <= capacity :
				new PreconditionException("bulkSize > 0 && bulkSize <= capacity");

		this.capacity = capacity;
		this.bulkSize = bulkSize;

		this.boundedBuffer = new ArrayBlockingQueue<>(capacity);
		this.takingInboundPort =
				new BulkBoundedBufferTakingInboundPort<>(
						takingInboundPortURI,
						this);
		this.takingInboundPort.publishPort();
		this.puttingInboundPort =
				new BulkBoundedBufferPuttingInboundPort<>(
						puttingInboundPortURI,
						this);
		this.puttingInboundPort.publishPort();

		this.getTracer().setTitle("BulkBoundedBuffer");
		this.getTracer().setRelativePosition(1, 1);
		this.toggleTracing();

		// Postconditions checking
		assert	capacity() == capacity :
				new PostconditionException("capacity() == capacity");
		assert	bulkSize() == bulkSize :
				new PostconditionException("bulkSize() == bulkSize");
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#shutdown()
	 */
	@Override
	public synchronized void	shutdown() throws ComponentShutdownException
	{
		try {
			this.takingInboundPort.unpublishPort();
			this.puttingInboundPort.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e) ;
		}
		super.shutdown();
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#capacity()
	 */
	@Override
	public int			capacity()
	{
		if (VERBOSE) {
			this.traceMessage("BulkBoundedBuffer::capacity returns: "
							  + this.capacity + "\n");
		}

		return this.capacity;
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI#bulkSize()
	 */
	@Override
	public int			bulkSize()
	{
		if (VERBOSE) {
			this.traceMessage("BulkBoundedBuffer::bulkSize returns: "
							  + this.bulkSize + "\n");
		}

		return this.bulkSize;
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#clear()
	 */
	public void			clear()
	{
		if (VERBOSE) {
			this.traceMessage("BulkBoundedBuffer::clear\n");
		}

		this.boundedBuffer.clear();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#size()
	 */
	public int			size()
	{
		int ret = this.boundedBuffer.size();

		if (VERBOSE) {
			this.traceMessage("BulkBoundedBuffer::size returns: " + ret + "\n");
		}

		assert	ret >= 0 && ret <= capacity() :
				new PostconditionException("return >= 0 && return <= capacity()");

		return ret;
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI#put(java.lang.Object)
	 */
	public void			put(T element) throws InterruptedException
	{
		assert	element != null : new PreconditionException("element != null");

		if (VERBOSE) {
			this.traceMessage(
					"BulkBoundedBuffer::put inserts: " + element + "\n");
		}

		this.boundedBuffer.put(element);
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingI#take()
	 */
	@SuppressWarnings("unchecked")
	public T[]			take() throws InterruptedException
	{
		// as this take service is meant to block when the queue is empty and
		// as drainTo does not block, a first element is obtained by a call to
		// take that will block if the queue is empty
		T value = this.boundedBuffer.take();
		// then drainTo can be used to get the rest of the bulk
		ArrayList<T> al = new ArrayList<T>();
		al.add(value);
		// minus one because the above value counts in the bulk size
		this.boundedBuffer.drainTo(al, this.bulkSize - 1);

		if (VERBOSE) {
			StringBuffer sb =
					new StringBuffer("BulkBoundedBuffer::take returns: [");
			for (int i = 0 ; i < al.size() ; i++) {
				sb.append(al.get(i));
				if ( i < al.size() - 1) {
					sb.append(", ");
				}
			}
			sb.append("]\n");
			this.traceMessage(sb.toString());
		}

		return al.toArray(((T[])new Object[]{}));
	}
}
// -----------------------------------------------------------------------------
