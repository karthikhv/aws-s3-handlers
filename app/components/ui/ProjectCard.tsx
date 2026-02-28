'use client';

import React from 'react';
import { motion } from 'framer-motion';

interface ProjectCardProps {
  title: string;
  description: string;
  tech: string[];
  githubUrl: string;
}

/**
 * ProjectCard Component
 * Minimal grid card for GitHub project links
 */
const ProjectCard: React.FC<ProjectCardProps> = ({
  title,
  description,
  tech,
  githubUrl,
}) => {
  // hover animation handled by Framer Motion props

  return (
    <motion.div
      className="bg-dark-bg border border-dark-border rounded-lg p-6 transition-transform duration-300"
      whileHover={{ scale: 1.02, boxShadow: '0 10px 15px rgba(0,0,0,0.3)' }}
    >
      <h3 className="text-xl font-semibold text-light-text mb-2">{title}</h3>
      <p className="text-light-muted text-sm mb-4 leading-relaxed">{description}</p>

      {tech.length > 0 && (
        <div className="flex flex-wrap gap-2 mb-4">
          {tech.map((t, i) => (
            <span
              key={i}
              className="px-2 py-0.5 text-xs font-medium border border-dark-border rounded text-light-muted"
            >
              {t}
            </span>
          ))}
        </div>
      )}

      <a
        href={githubUrl}
        target="_blank"
        rel="noopener noreferrer"
        className="inline-flex items-center gap-1 text-light-text font-semibold text-sm border border-dark-border px-3 py-1 rounded hover:border-light-text hover:bg-dark-surface transition-colors"
      >
        View Repository →
      </a>
    </motion.div>
  );
};

export default ProjectCard;
