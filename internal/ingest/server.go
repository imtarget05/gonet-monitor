package ingest

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"gonet-monitor/internal/monitor"
)

type Server struct {
	tcpListener net.Listener
	udpConn     *net.UDPConn
	events      chan<- monitor.Event

	mu      sync.Mutex
	conns   map[net.Conn]struct{}
	closed  bool
	runOnce sync.Once
	wg      sync.WaitGroup
	close   sync.Once
}

func Listen(tcpAddress, udpAddress string, events chan<- monitor.Event) (*Server, error) {
	if events == nil {
		return nil, errors.New("events channel must not be nil")
	}

	tcpListener, err := net.Listen("tcp", tcpAddress)
	if err != nil {
		return nil, err
	}

	udpAddr, err := net.ResolveUDPAddr("udp", udpAddress)
	if err != nil {
		tcpListener.Close()
		return nil, err
	}
	udpConn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		tcpListener.Close()
		return nil, err
	}

	return &Server{
		tcpListener: tcpListener,
		udpConn:     udpConn,
		events:      events,
		conns:       make(map[net.Conn]struct{}),
	}, nil
}

func (s *Server) TCPAddr() string {
	return s.tcpListener.Addr().String()
}

func (s *Server) UDPAddr() string {
	return s.udpConn.LocalAddr().String()
}

func (s *Server) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context must not be nil")
	}

	started := false
	s.runOnce.Do(func() {
		started = true
	})
	if !started {
		return errors.New("server can only be run once")
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stopClose := context.AfterFunc(runCtx, s.shutdown)
	defer stopClose()

	errCh := make(chan error, 2)
	s.wg.Add(2)
	go func() {
		defer s.wg.Done()
		errCh <- s.acceptTCP(runCtx)
	}()
	go func() {
		defer s.wg.Done()
		errCh <- s.readUDP(runCtx)
	}()

	var runErr error
	select {
	case <-runCtx.Done():
	case runErr = <-errCh:
	}
	cancel()
	s.shutdown()
	s.wg.Wait()
	return runErr
}

func (s *Server) acceptTCP(ctx context.Context) error {
	for {
		conn, err := s.tcpListener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			continue
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go func() {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
				conn.Close()
			}()
			s.readTCP(ctx, conn)
		}()
	}
}

func (s *Server) readTCP(ctx context.Context, conn net.Conn) {
	buffer := make([]byte, 32*1024)
	for {
		n, err := conn.Read(buffer)
		if n > 0 {
			event := monitor.Event{
				Protocol:   "tcp",
				RemoteAddr: conn.RemoteAddr().String(),
				Bytes:      n,
				At:         time.Now(),
			}
			select {
			case s.events <- event:
			case <-ctx.Done():
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *Server) readUDP(ctx context.Context) error {
	buffer := make([]byte, 65535)
	for {
		n, remoteAddr, err := s.udpConn.ReadFromUDP(buffer)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		event := monitor.Event{
			Protocol:   "udp",
			RemoteAddr: remoteAddr.String(),
			Bytes:      n,
			At:         time.Now(),
		}
		select {
		case s.events <- event:
		case <-ctx.Done():
			return nil
		}
	}
}

func (s *Server) shutdown() {
	s.close.Do(func() {
		s.mu.Lock()
		s.closed = true
		for conn := range s.conns {
			conn.Close()
		}
		s.mu.Unlock()
		s.tcpListener.Close()
		s.udpConn.Close()
	})
}
