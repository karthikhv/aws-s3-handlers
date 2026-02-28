'use client';

import React from 'react';
import { motion } from 'framer-motion';

interface ProjectCard3DProps {
  title: string;
  description: string;
  tech: string[];
  githubUrl: string;
}

const ProjectCard3D: React.FC<ProjectCard3DProps> = ({
  title,
  description,
  tech,
  githubUrl,
}) => {
  return (
    <motion.a
      href={githubUrl}
      target="_blank"
      rel="noopener noreferrer"
      className="relative group block bg-dark-bg/80 border border-dark-border rounded-2xl p-6 backdrop-blur-md overflow-hidden transition-transform duration-300"
      whileHover={{ scale: 1.02, y: -4 }}
    >
      {/* gradient border overlay */}
      <span className="absolute inset-0 rounded-2xl border-2 border-transparent group-hover:border-gradient animate-border"></span>
      <h3 className="text-xl font-semibold text-light-text mb-2">{title}</h3>
      <p className="text-light-muted text-sm mb-4 leading-relaxed">
        {description}
      </p>
      <div className="flex flex-wrap gap-2">
        {tech.map((t, i) => (
          <span
            key={i}
            className="px-2 py-0.5 text-xs font-medium border border-dark-border rounded-full text-light-muted"
          >
            {t}
          </span>
        ))}
      </div>
    </motion.a>
  );
};

export default ProjectCard3D;
