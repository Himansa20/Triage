package com.example.triage.agent.infrastructure;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.identity.domain.Role;
import com.example.triage.ticket.domain.TicketCategory;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import jakarta.persistence.LockModeType;

import org.springframework.data.jpa.repository.Lock;

import java.util.List;

import java.util.Optional;

public interface AgentProfileRepository
    extends JpaRepository<AgentProfile, Long> {

  Optional<AgentProfile> findByUserId(Long userId);

  Optional<AgentProfile> findByUserEmail(String email);

  boolean existsByUserId(Long userId);

  List<AgentProfile> findAllByOrderByCreatedAtDesc();

  @Query("""
      SELECT DISTINCT ap
      FROM AgentProfile ap
      JOIN ap.expertiseCategories category
      WHERE ap.user.enabled = true
        AND ap.user.role = :role
        AND ap.availability = :availability
        AND category = :category
      ORDER BY ap.id ASC
      """)
  List<AgentProfile> findRoutingCandidates(
      @Param("role") Role role,
      @Param("availability") AgentAvailability availability,
      @Param("category") TicketCategory category);

  @Lock(LockModeType.PESSIMISTIC_WRITE)
  @Query("""
      SELECT ap
      FROM AgentProfile ap
      WHERE ap.id = :agentId
      """)
  Optional<AgentProfile> findByIdForUpdate(
      @Param("agentId") Long agentId);

  @Query("""
      SELECT DISTINCT ap
      FROM AgentProfile ap
      JOIN ap.user u
      WHERE u.enabled = true
        AND ap.availability = :availability
        AND :category MEMBER OF ap.expertiseCategories
      ORDER BY ap.id ASC
      """)
  List<AgentProfile> findRoutingCandidates(
      @Param("category") TicketCategory category,
      @Param("availability") AgentAvailability availability);
}