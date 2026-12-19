package com.example.triage.agent.application;

import com.example.triage.agent.api.dto.AgentResponse;
import com.example.triage.agent.api.dto.CreateAgentRequest;
import com.example.triage.agent.api.dto.UpdateExpertiseRequest;
import com.example.triage.agent.api.dto.UpdateCapacityRequest;
import com.example.triage.agent.api.dto.UpdateAvailabilityRequest;
import com.example.triage.agent.api.dto.UpdateAgentEnabledRequest;
import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.agent.infrastructure.AgentProfileRepository;

import com.example.triage.identity.application.AgentAccountService;
import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;

import com.example.triage.shared.exception.ResourceNotFoundException;

import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.example.triage.ticket.application.IntelligentRoutingService;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import java.util.List;

@Service
public class AgentService {

        private final AgentProfileRepository agentProfileRepository;
        private final AgentAccountService agentAccountService;
        private final AgentRoutingService agentRoutingService;
        private final IntelligentRoutingService intelligentRoutingService;

        public AgentService(
                        AgentProfileRepository agentProfileRepository,
                        AgentAccountService agentAccountService,
                        AgentRoutingService agentRoutingService,
                        IntelligentRoutingService intelligentRoutingService) {

                this.agentProfileRepository = agentProfileRepository;
                this.agentAccountService = agentAccountService;
                this.agentRoutingService = agentRoutingService;
                this.intelligentRoutingService = intelligentRoutingService;
        }

        // Admin Operation

        @Transactional
        public AgentResponse createAgent(CreateAgentRequest request) {

                requireRole(Role.ADMIN);

                User agent = agentAccountService.createAgentAccount(
                                request.name(),
                                request.email(),
                                request.password());

                AgentProfile agentProfile = new AgentProfile(
                                agent,
                                request.expertiseCategories(),
                                request.maxActiveTickets());

                AgentProfile savedProfile = agentProfileRepository.save(agentProfile);

                return AgentResponse.from(savedProfile);
        }

        private AgentProfile findLockedAgentProfileById(Long agentId) {

                return agentRoutingService
                                .lockAgentForAssignment(agentId)
                                .orElseThrow(() -> new ResourceNotFoundException(
                                                "Agent profile not found"));
        }

        @Transactional(readOnly = true)
        public List<AgentResponse> getAllAgents() {

                requireRole(Role.ADMIN);

                return agentProfileRepository
                                .findAllByOrderByCreatedAtDesc()
                                .stream()
                                .map(AgentResponse::from)
                                .toList();
        }

        @Transactional(readOnly = true)
        public AgentResponse getAgentById(Long agentId) {

                requireRole(Role.ADMIN);

                AgentProfile agentProfile = findAgentProfileById(agentId);

                return AgentResponse.from(agentProfile);
        }

        @Transactional
        public AgentResponse updateExpertise(
                        Long agentId,
                        UpdateExpertiseRequest request) {

                requireRole(Role.ADMIN);

                AgentProfile agentProfile = findLockedAgentProfileById(agentId);

                agentProfile.updateExpertiseCategories(
                                request.expertiseCategories());

                return AgentResponse.from(agentProfile);
        }

        @Transactional
        public AgentResponse updateCapacity(
                        Long agentId,
                        UpdateCapacityRequest request) {

                requireRole(Role.ADMIN);

                AgentProfile agentProfile = findLockedAgentProfileById(agentId);

                int requestedCapacity = request.maxActiveTickets();

                if (requestedCapacity <= 0) {

                        throw new IllegalArgumentException(
                                        "Maximum active ticket capacity must be greater than zero");
                }

                long activeTickets = intelligentRoutingService.countActiveTickets(agentId);

                if (requestedCapacity < activeTickets) {

                        throw new ResponseStatusException(
                                        HttpStatus.CONFLICT,
                                        "Maximum capacity cannot be lower than current active ticket workload");
                }

                agentProfile.updateCapacity(requestedCapacity);

                return AgentResponse.from(agentProfile);
        }

        @Transactional
        public AgentResponse updateEnabledStatus(
                        Long agentId,
                        UpdateAgentEnabledRequest request) {

                requireRole(Role.ADMIN);

                AgentProfile agentProfile = findLockedAgentProfileById(agentId);

                boolean wasEnabled = agentProfile.getUser().isEnabled();

                agentAccountService.updateAgentEnabledStatus(
                                agentProfile.getUser().getId(),
                                request.enabled());

                if (!request.enabled() || !wasEnabled) {

                        if (agentProfile.getAvailability() != AgentAvailability.OFFLINE) {

                                agentProfile.updateAvailability(
                                                AgentAvailability.OFFLINE);
                        }
                }

                return AgentResponse.from(agentProfile);
        }

        // Agent Operation

        @Transactional(readOnly = true)
        public AgentResponse getMyProfile() {

                AgentProfile agentProfile = findAuthenticatedAgentProfile();

                return AgentResponse.from(agentProfile);
        }

        @Transactional
        public AgentResponse updateMyAvailability(
                        UpdateAvailabilityRequest request) {

                AgentProfile authenticatedProfile = findAuthenticatedAgentProfile();

                AgentProfile agentProfile = findLockedAgentProfileById(
                                authenticatedProfile.getId());

                User user = agentProfile.getUser();

                // Revalidate after acquiring the lock.
                if (!user.isEnabled()
                                || user.getRole() != Role.AGENT) {

                        throw new AccessDeniedException(
                                        "Agent account is not authorized");
                }

                agentProfile.updateAvailability(
                                request.availability());

                return AgentResponse.from(agentProfile);
        }

        // Private Helper Method

        private AgentProfile findAgentProfileById(Long agentId) {

                return agentProfileRepository.findById(agentId)
                                .orElseThrow(() -> new ResourceNotFoundException(
                                                "Agent profile not found"));
        }

        private AgentProfile findAuthenticatedAgentProfile() {

                Authentication authentication = requireRole(Role.AGENT);

                String email = authentication.getName();

                AgentProfile agentProfile = agentProfileRepository
                                .findByUserEmail(email)
                                .orElseThrow(() -> new ResourceNotFoundException(
                                                "Agent profile not found"));

                User user = agentProfile.getUser();

                if (!user.isEnabled() || user.getRole() != Role.AGENT) {

                        throw new AccessDeniedException(
                                        "Agent account is not authorized");
                }

                return agentProfile;
        }

        private Authentication requireRole(Role role) {

                Authentication authentication = SecurityContextHolder.getContext()
                                .getAuthentication();

                if (authentication == null
                                || !authentication.isAuthenticated()
                                || authentication.getAuthorities()
                                                .stream()
                                                .noneMatch(authority -> authority.getAuthority()
                                                                .equals("ROLE_" + role.name()))) {

                        throw new AccessDeniedException(
                                        "You do not have permission to perform this operation");
                }

                return authentication;
        }
}