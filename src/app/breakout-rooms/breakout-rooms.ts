import { Component, ChangeDetectionStrategy, inject } from '@angular/core';
import { AllocationResults } from '../allocation-results/allocation-results';
import { Allocation } from '../allocation';
import { AllocatingService } from '../allocating.service';

@Component({
  selector: 'app-breakout-rooms',
  imports: [AllocationResults],
  templateUrl: './breakout-rooms.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  styleUrl: './breakout-rooms.scss'
})
export class BreakoutRooms {

  allocatingService: AllocatingService = inject(AllocatingService);
  allocations: Allocation[];
  filteredAllocationList: Allocation[];

  constructor() {
    this.allocations = this.allocatingService.getAllAllocations();
    this.filteredAllocationList = this.allocations;
  }

  filterResults(numberOfParticipants: string) {
    if (!numberOfParticipants) {
      this.filteredAllocationList = [];
      return;
    }

    this.filteredAllocationList = this.allocations.filter((allocation) =>
      allocation?.numberOfParticipants === Number(numberOfParticipants),
    );
  }
} 
