'use client';

import React from 'react';
import { motion } from 'framer-motion';
import projects from '../../../data/projects';
import ProjectCard3D from '../ProjectCard3D';
import AnimatedSection from '../AnimatedSection';

/**
 * Projects Section (formerly Featured Projects)
 * Grid of GitHub repositories driven by data file
 */
const FeaturedProjectsSection: React.FC = () => {
  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.1, delayChildren: 0.2 },
    },
  };

  return (
    <section id="work" className="py-20 md:py-32 border-t border-dark-border">
      <div className="container-max">
        <motion.div
          initial="hidden"
          whileInView="visible"
          viewport={{ once: true, margin: '-100px' }}
          variants={containerVariants}
        >
          {/* Section Header */}
          <motion.h2
            className="text-5xl md:text-7xl font-bold text-light-text mb-16 md:mb-24"
            style={{ letterSpacing: '0.08em' }}
            variants={containerVariants}
          >
            02. Selected Engineering & Data Projects
          </motion.h2>

          {/* Projects Grid */}
          <motion.div
            className="grid grid-cols-1 md:grid-cols-2 gap-8"
            variants={containerVariants}
          >
            {projects.map((proj) => (
              <AnimatedSection key={proj.title} className="w-full">
                <ProjectCard3D
                  title={proj.title}
                  description={proj.description}
                  tech={proj.tech}
                  githubUrl={proj.githubUrl}
                />
              </AnimatedSection>
            ))}
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default FeaturedProjectsSection;
